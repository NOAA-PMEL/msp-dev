# Neousys POC-715 Stabilization & Watchdog Setup Guide

This guide reproduces the stabilization configuration applied to `mspmain01` (Neousys POC-715, Alder Lake-N, Ubuntu 22.04 / kernel `5.15.x`) to prevent silent hard freezes and recover from intermittent network drops.

## Prerequisite: BIOS Configuration

Before running the Linux steps below, disable CPU C-states in the POC-715 BIOS. After booting into Ubuntu, verify that Linux sees no deep idle states:

```bash
cat /sys/devices/system/cpu/cpu0/cpuidle/state*/name 2>/dev/null || echo "cpuidle disabled (C0 only)"
```

**Expected output:** `cpuidle disabled (C0 only)` (or only `POLL`/`C1` states).

---

## Step 1: Disable PCIe ASPM in GRUB

Prevent PCIe link power management from hanging the onboard Ethernet controller by adding `pcie_aspm=off` to the kernel command line.

```bash
sudo mkdir -p /etc/default/grub.d
sudo tee /etc/default/grub.d/99-pcie-aspm.cfg >/dev/null <<'EOF'
GRUB_CMDLINE_LINUX_DEFAULT="$GRUB_CMDLINE_LINUX_DEFAULT pcie_aspm=off"
EOF
sudo update-grub
grep -m 1 "pcie_aspm=off" /boot/grub/grub.cfg
```

**Verification:** `grep` outputs a `linux /boot/vmlinuz-...` line containing `pcie_aspm=off`.

---

## Step 2: Configure `systemd` PID 1 Hardware Watchdog

Configure `systemd` (PID 1) to feed the hardware watchdog every 30 seconds so the POC-715 automatically resets if the Linux kernel hard-locks.

```bash
sudo mkdir -p /etc/systemd/system.conf.d
sudo tee /etc/systemd/system.conf.d/watchdog.conf >/dev/null <<'EOF'
[Manager]
RuntimeWatchdogSec=30s
RebootWatchdogSec=2min
EOF
```

**Verification:**

```bash
cat /etc/systemd/system.conf.d/watchdog.conf
```

Confirm both `RuntimeWatchdogSec=30s` and `RebootWatchdogSec=2min` are present.

---

## Step 3: Load `iTCO_wdt` Past Ubuntu's Kernel Blacklist

Ubuntu 22.04 blacklists the Intel TCO watchdog (`iTCO_wdt`) by default. Create an early-boot `systemd` service to load `iTCO_wdt` explicitly and re-execute PID 1 so it attaches to `/dev/watchdog`.

```bash
sudo tee /etc/systemd/system/enable-itco-watchdog.service >/dev/null <<'EOF'
[Unit]
Description=Load Intel TCO hardware watchdog bypassing kernel blacklist
DefaultDependencies=no
After=systemd-udevd.service
Before=basic.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/sbin/modprobe iTCO_wdt
ExecStartPost=/bin/systemctl daemon-reexec

[Install]
WantedBy=sysinit.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable --now enable-itco-watchdog.service
```

> **Note:** During `enable --now`, you may see `Warning! D-Bus connection terminated. / Failed to wait for response: Connection reset by peer`. This is expected because `ExecStartPost=/bin/systemctl daemon-reexec` restarts PID 1 mid-command to attach to `/dev/watchdog`.

**Verification:**

```bash
sudo ls -l /proc/1/fd | grep watchdog
systemctl show -p RuntimeWatchdogUSec
```

Confirm PID 1 holds `/dev/watchdog` (or `/dev/watchdog0`) open and `RuntimeWatchdogUSec=30s`.

---

## Step 4: Install the Staged Network Recovery Script

> **Duplicate Host Note:** Update `IFACE`, `GATEWAY`, and log/file names below if the duplicate POC-715 uses a different network interface, gateway IP, or hostname. Do not shorten the 3-failure threshold or the 1800-second reboot cooldown, as these prevent boot loops if the upstream switch powers up slower than the POC-715.

```bash
sudo tee /usr/local/sbin/mspmain01-net-watchdog.sh >/dev/null <<'EOF'
#!/usr/bin/env bash
set -u

IFACE="enp1s0f0"
GATEWAY="10.55.169.210"
STATE_FILE="/run/mspmain01-net-fail.count"
REBOOT_GUARD="/var/lib/mspmain01-net-watchdog.last_reboot"
REBOOT_COOLDOWN_SEC=1800

if ping -I "$IFACE" -c 3 -W 2 "$GATEWAY" >/dev/null 2>&1; then
    rm -f "$STATE_FILE"
    exit 0
fi

FAILS=0
if [[ -f "$STATE_FILE" ]]; then
    FAILS=$(cat "$STATE_FILE" 2>/dev/null || echo 0)
fi
FAILS=$((FAILS + 1))
echo "$FAILS" > "$STATE_FILE"

logger -t mspmain01-net-watchdog "Gateway $GATEWAY unreachable on $IFACE (consecutive failures: $FAILS)"

if (( FAILS < 3 )); then
    logger -t mspmain01-net-watchdog "Reconfiguring $IFACE via systemd-networkd..."
    ip link set "$IFACE" down || true
    sleep 2
    ip link set "$IFACE" up || true
    networkctl reconfigure "$IFACE" || systemctl restart systemd-networkd
    exit 0
fi

NOW=$(date +%s)
LAST_REBOOT=0
if [[ -f "$REBOOT_GUARD" ]]; then
    LAST_REBOOT=$(cat "$REBOOT_GUARD" 2>/dev/null || echo 0)
fi

if (( NOW - LAST_REBOOT < REBOOT_COOLDOWN_SEC )); then
    logger -t mspmain01-net-watchdog "Reboot suppressed (last watchdog reboot was $((NOW - LAST_REBOOT))s ago). Restarting systemd-networkd instead."
    systemctl restart systemd-networkd
    exit 0
fi

echo "$NOW" > "$REBOOT_GUARD"
sync
logger -t mspmain01-net-watchdog "Network unrecoverable after $FAILS checks. Rebooting mspmain01."
systemctl reboot
EOF

sudo chmod 755 /usr/local/sbin/mspmain01-net-watchdog.sh
```

**Verification:**

```bash
bash -n /usr/local/sbin/mspmain01-net-watchdog.sh && sudo /usr/local/sbin/mspmain01-net-watchdog.sh && echo "SCRIPT_OK"
```

Confirm the command prints `SCRIPT_OK` with zero errors.

---

## Step 5: Create and Enable the Network Watchdog Service and Timer

Schedule the network recovery script to run every 2 minutes, starting 3 minutes after boot.

```bash
sudo tee /etc/systemd/system/mspmain01-net-watchdog.service >/dev/null <<'EOF'
[Unit]
Description=Network reachability check and staged recovery for enp1s0f0
After=network-online.target systemd-networkd.service

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/mspmain01-net-watchdog.sh
EOF

sudo tee /etc/systemd/system/mspmain01-net-watchdog.timer >/dev/null <<'EOF'
[Unit]
Description=Run mspmain01 network watchdog every 2 minutes

[Timer]
OnBootSec=3min
OnUnitActiveSec=2min
AccuracySec=10s

[Install]
WantedBy=timers.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable --now mspmain01-net-watchdog.timer
```

**Verification:**

```bash
systemctl list-timers mspmain01-net-watchdog.timer
```

Confirm a `NEXT` trigger timestamp is scheduled.

---

## Step 6: Reboot and Run Final Verification

Reboot the system to activate `pcie_aspm=off` and confirm all services persist across boots:

```bash
sudo reboot
```

After reconnecting, run the full verification suite:

```bash
cat /proc/cmdline
sudo ls -l /proc/1/fd | grep watchdog
systemctl show -p RuntimeWatchdogUSec
systemctl is-active enable-itco-watchdog.service mspmain01-net-watchdog.timer
systemctl list-timers mspmain01-net-watchdog.timer
```

**Expected results:**
1. `/proc/cmdline` includes `pcie_aspm=off`.
2. `/proc/1/fd` shows PID 1 holding `/dev/watchdog` (or `/dev/watchdog0`) open.
3. `RuntimeWatchdogUSec=30s`.
4. Both `enable-itco-watchdog.service` and `mspmain01-net-watchdog.timer` report `active`.
5. `mspmain01-net-watchdog.timer` displays a scheduled `NEXT` run time.