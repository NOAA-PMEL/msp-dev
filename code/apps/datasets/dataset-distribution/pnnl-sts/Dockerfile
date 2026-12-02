FROM ghcr.io/noaa-pmel/msp/sts-binary:0.1.0

WORKDIR /home/beacons/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY main.py .

RUN chown -R beacons:beacons /home/beacons

# USER beacons

CMD ["./start.sh"]

# FROM python:3.11-slim

# # Add strace to our installation list
# RUN apt-get update && apt-get install -y unzip ca-certificates dos2unix strace && rm -rf /var/lib/apt/lists/*

# RUN groupadd -g 1000 beacons && \
#     useradd -u 1000 -g beacons -m -s /bin/bash beacons

# WORKDIR /home/beacons/app

# COPY requirements.txt .
# RUN pip install --no-cache-dir -r requirements.txt

# COPY main.py .
# # COPY start.sh .
# # RUN chmod +x start.sh

# # Unzip and sanitize
# # COPY sts.zip .
# # RUN unzip sts.zip -d /home/beacons/app/ && rm sts.zip
# # RUN dos2unix /home/beacons/app/sts.yaml
# COPY sts-linux-amd64 ./sts-linux-amd64
# RUN chmod +x /home/beacons/app/sts-linux-amd64

# RUN mkdir -p /datasets/beacons/sts \
#     && chown -R beacons:beacons /home/beacons \
#     && chown -R beacons:beacons /datasets/beacons/sts

# # USER beacons

# CMD ["./start.sh"]