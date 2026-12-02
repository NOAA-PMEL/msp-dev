import os
import logging
import httpx
from fastapi import FastAPI, Request, status, Response, BackgroundTasks
from cloudevents.http import from_http
from pydantic_settings import BaseSettings
from logfmter import Logfmter

class Settings(BaseSettings):
    host: str = "0.0.0.0"
    service_port: int = 8080
    log_level: str = "INFO"
    daq_id: str = "default"

    class Config:
        env_prefix = "PNNL_STS_"
        case_sensitive = False

handler = logging.StreamHandler()
handler.setFormatter(Logfmter())
logging.basicConfig(handlers=[handler])
L = logging.getLogger("pnnl-sts")

config = Settings()
L.setLevel(config.log_level.upper())

app = FastAPI()

STS_OUTBOX_DIR = "/datasets/beacons/sts"

@app.on_event("startup")
async def startup():
    os.makedirs(STS_OUTBOX_DIR, exist_ok=True)
    L.info("PNNL STS Webhook Receiver initialized.", extra={"outbox": STS_OUTBOX_DIR})

async def process_sts_transfer(filename: str, download_url: str, delete_url: str):
    """Downloads a QC'd dataset and renames it for the STS Go binary."""
    
    # TRANSLATION: Convert internal ISO timestamp to PNNL format
    # Example: san_hnl.metnav_5min.a1.20260611T041000Z.nc -> san_hnl.metnav_5min.a1.20260611.041000.nc
    sts_filename = filename.replace("T", ".").replace("Z", "")
    
    local_path = os.path.join(STS_OUTBOX_DIR, sts_filename)
    
    try:
        # 1. Download the file into the outbox folder using the NEW name
        L.info("Staging file into STS outbox...", extra={
            "original_file": filename, 
            "sts_file": sts_filename,
            "path": local_path
        })
        
        async with httpx.AsyncClient() as client:
            resp = await client.get(download_url, timeout=30.0)
            resp.raise_for_status()
            with open(local_path, "wb") as f:
                f.write(resp.content)

        L.info("File staged successfully. Handing off to STS Go Binary.", extra={"sts_file": sts_filename})

        # 2. Tell the central storage PVC it is safe to clean up space
        if delete_url:
            L.info("Sending cleanup request to storage vault...", extra={"processed_file": filename})
            async with httpx.AsyncClient() as client:
                del_resp = await client.delete(delete_url, timeout=10.0)
                del_resp.raise_for_status()
                L.info("Storage PVC cleanup confirmed.")

    except Exception as e:
        L.error("STS staging failed", extra={"processed_file": filename, "reason": str(e)})

@app.post("/")
async def handle_event(request: Request, background_tasks: BackgroundTasks):
    try:
        ce = from_http(request.headers, await request.body())
        if ce.get("type") == "envds.dataset.stored":
            data = ce.data
            dataset_id = data.get("dataset_id", "")
            stage = data.get("stage", "")
            
            # STRICT FILTER: Only allow .a1 datasets that have passed the 'qc' stage!
            if ".a1" in dataset_id and stage == "qc":
                L.info(f"PNNL STS Service triggered", extra={"dataset": dataset_id})
                background_tasks.add_task(
                    process_sts_transfer, 
                    data["filename"], 
                    data["download_url"],
                    data.get("delete_url")
                )
                
    except Exception as e:
        L.error("Event handling failed", extra={"reason": str(e)})
        
    return Response(status_code=status.HTTP_204_NO_CONTENT)