import os
import consul
import time
import uuid
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import hazelcast
import logging
import httpx
from consul_client import get_consul_client, get_config

app = FastAPI()
logger = logging.getLogger("logging-service")
logging.basicConfig(level=logging.INFO)

MY_ADDRESS = os.getenv("MY_ADDRESS", "http://logging-service1:8000")
SERVICE_NAME = os.getenv("SERVICE_NAME", "logging-service")

hazelcast_client = None
message_map = None
INSTANCE_ID = os.getenv("HOSTNAME", f"logging-{os.getpid()}")


class LogMessage(BaseModel):
    uuid: str
    msg: str


def register_in_consul():
    try:
        c = get_consul_client()
        service_id = f"{SERVICE_NAME}-{os.getenv('HOSTNAME', 'unknown')}"
        address = MY_ADDRESS.split("://")[-1].split(":")[0]
        port = int(MY_ADDRESS.split(":")[-1])

        c.agent.service.register(
            name=SERVICE_NAME,
            service_id=service_id,
            address=address,
            port=port,
            tags=["python", "fastapi"],
            check=consul.Check.http(
                url=f"http://{address}:{port}/health",
                interval="10s",
                timeout="5s"
            )
        )
        logger.info(f"Registered in Consul: {service_id}")
    except Exception as e:
        logger.error(f"Consul registration failed: {e}")


@app.on_event("startup")
def startup_event():
    global hazelcast_client, message_map
    register_in_consul()
    try:
        HZ_SERVERS = get_config("hazelcast/servers", 
                               "hazelcast1:5701,hazelcast2:5701,hazelcast3:5701").split(",")
        CLUSTER_NAME = get_config("hazelcast/cluster_name", "dev")

        hazelcast_client = hazelcast.HazelcastClient(
            cluster_members=HZ_SERVERS,
            cluster_name=CLUSTER_NAME
        )
        message_map = hazelcast_client.get_map("transaction_logs").blocking()
        logger.info(f"{INSTANCE_ID} successfully connected to Hazelcast cluster")
    except Exception as e:
        logger.error(f"Hazelcast connection failed: {e}")


@app.on_event("shutdown")
def shutdown_event():
    global hazelcast_client
    if hazelcast_client:
        hazelcast_client.shutdown()
        logger.info(f"{INSTANCE_ID} Hazelcast client shutdown")


@app.post("/log")
def log_message(log: LogMessage):
    if message_map is None:
        logger.error("Hazelcast map not initialized")
        return {"status": "error", "message": "Hazelcast not ready"}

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


@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "service": SERVICE_NAME,
        "instance": INSTANCE_ID
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
