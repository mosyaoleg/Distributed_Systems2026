import os
import time
import uuid
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import hazelcast
import logging
import httpx

CONFIG_SERVER = os.getenv("CONFIG_SERVER_URL", "http://config-server:8000")
MY_ADDRESS    = os.getenv("MY_ADDRESS", "http://logging-service1:8000")
app = FastAPI()
logger = logging.getLogger("logging-service")
logging.basicConfig(level=logging.INFO)
hazelcast_client = None
message_map = None
INSTANCE_ID = os.getenv("HOSTNAME", f"logging-{os.getpid()}")

class LogMessage(BaseModel):
    uuid: str
    msg: str

@app.on_event("startup")
def startup_event():
    global hazelcast_client, message_map

    servers = os.getenv("HAZELCAST_SERVERS", "hazelcast1:5701").split(",")
    cluster_name = os.getenv("CLUSTER_NAME", "dev")
    hazelcast_client = hazelcast.HazelcastClient(
        cluster_name=cluster_name,
        cluster_members=servers,
        lifecycle_listeners=[
            lambda state: logger.info(f"{INSTANCE_ID} Hazelcast lifecycle: {state}")
        ]
    )

    message_map = hazelcast_client.get_map("transaction_logs").blocking()
    logger.info(f"{INSTANCE_ID} successfully connected to Hazelcast cluster '{cluster_name}'")
    logger.info(f"   Servers: {servers}")

    try:
        r = httpx.post(
            f"{CONFIG_SERVER}/register",
            params={"service_name": "logging-service", "address": MY_ADDRESS}
        )
        logger.info(f"[logging] Registered in config-server: {r.json()}")
    except Exception as e:
        logger.warning(f"[logging] Config-server registration failed: {e}")

@app.on_event("shutdown")
def shutdown_event():
    global hazelcast_client
    if hazelcast_client:
        hazelcast_client.shutdown()
        logger.info(f"{INSTANCE_ID} Hazelcast client shutdown")

@app.post("/log")
def log_message(log: LogMessage):
    start = time.perf_counter()
    message_map.put(log.uuid, log.msg)
    logging_time = time.perf_counter() - start
    logger.info(f"[{INSTANCE_ID}] Received msg → UUID: {log.uuid} | Message: {log.msg} | time: {logging_time:.6f}s")
    return {
        "status": "logged",
        "instance": INSTANCE_ID,
        "logging_time": logging_time
    }

@app.get("/logs")
def get_all_logs():
    if message_map is None:
        raise HTTPException(status_code=500, detail="Hazelcast not connected")

    all_messages = message_map.values()
    return {
        "total": len(all_messages),
        "messages": all_messages,
        "instance": INSTANCE_ID
    }

@app.get("/stats")
def hazelcast_stats():
    if message_map is None:
        raise HTTPException(status_code=500, detail="Hazelcast not connected")
    size = message_map.size()
    return {
        "map_size": size,
        "instance": INSTANCE_ID
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
