import os
import uuid
import json
import random
import logging
import httpx
import hazelcast
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

app = FastAPI()
logger = logging.getLogger("facade-service")
logging.basicConfig(level=logging.INFO)

CONFIG_SERVER = os.getenv("CONFIG_SERVER_URL", "http://config-server:8000")
MY_ADDRESS    = os.getenv("MY_ADDRESS", "http://facade-service:8000")
HZ_SERVERS    = os.getenv("HAZELCAST_SERVERS", "hazelcast1:5701,hazelcast2:5701,hazelcast3:5701").split(",")
CLUSTER_NAME  = os.getenv("CLUSTER_NAME", "dev")

hz_client = None
mq = None

class Message(BaseModel):
    user_id: str
    amount: float
    msg: str

class TransactionMessage(BaseModel):
    transaction_id: str
    user_id: str
    amount: float
    msg: str

def get_service_addresses(service_name: str) -> list[str]:
    try:
        r = httpx.get(f"{CONFIG_SERVER}/services/{service_name}", timeout=3)
        addresses = r.json().get("addresses", [])
        if not addresses:
            raise Exception(f"No addresses for {service_name}")
        return addresses
    except Exception as e:
        logger.error(f"[facade] Config-server error for {service_name}: {e}")
        raise HTTPException(status_code=503, detail=f"Cannot resolve {service_name}")

def pick_random(service_name: str) -> str:
    return random.choice(get_service_addresses(service_name))

@app.on_event("startup")
def startup_event():
    global hz_client, mq
    hz_client = hazelcast.HazelcastClient(
        cluster_members=HZ_SERVERS,
        cluster_name=CLUSTER_NAME
    )
    mq = hz_client.get_queue("counter-queue").blocking()
    logger.info("[facade] Connected to Hazelcast Queue 'counter-queue'")
    try:
        r = httpx.post(
            f"{CONFIG_SERVER}/register",
            params={"service_name": "facade-service", "address": MY_ADDRESS}
        )
        logger.info(f"[facade] Registered in config-server: {r.json()}")
    except Exception as e:
        logger.warning(f"[facade] Config-server registration failed: {e}")

@app.post("/transaction")
def post_transaction(message: Message):
    transaction_id = str(uuid.uuid4().int)[:16]
    try:
        log_url = pick_random("logging-service")
        r = httpx.post(f"{log_url}/log", json={
            "uuid": transaction_id,
            "msg": message.msg
        }, timeout=5)
        logger.info(f"[facade] Logged to {log_url}: {r.status_code}")
    except Exception as e:
        logger.error(f"[facade] Logging failed: {e}")

    tx_message = TransactionMessage(
        transaction_id=transaction_id,
        user_id=message.user_id,
        amount=message.amount,
        msg=message.msg
    )
    mq.put(tx_message.json())
    logger.info(f"[facade] Put to MQ: user={message.user_id}, amount={message.amount}, msg={message.msg}")

    return {"transaction_id": transaction_id, "status": "queued"}

@app.get("/logs")
def get_logs():
    log_url = pick_random("logging-service")
    try:
        r = httpx.get(f"{log_url}/logs", timeout=5)
        return r.json()
    except Exception as e:
        raise HTTPException(status_code=503, detail=str(e))

@app.get("/balance/{user_id}")
def get_balance(user_id: str):
    counter_url = pick_random("counter-service")
    try:
        r = httpx.get(f"{counter_url}/user/{user_id}", timeout=5)
        return r.json()
    except Exception as e:
        logger.error(f"[facade] Counter-service unreachable: {e}")
        return {"user_id": user_id, "balance": None, "error": str(e)}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
