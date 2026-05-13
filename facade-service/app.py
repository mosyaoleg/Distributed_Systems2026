import os
import consul
import uuid
import json
import random
import logging
import httpx
import hazelcast
import time
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from consul_client import get_consul_client, get_config

app = FastAPI()
logger = logging.getLogger("facade-service")
logging.basicConfig(level=logging.INFO)

MY_ADDRESS = os.getenv("MY_ADDRESS", "http://facade-service:8000")
SERVICE_NAME = os.getenv("SERVICE_NAME", "facade-service")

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


def get_service_addresses(service_name: str):
    try:
        c = get_consul_client()
        services = c.health.service(service_name, passing=True)[1]
        addresses = []
        for service in services:
            addr = f"http://{service['Service']['Address']}:{service['Service']['Port']}"
            addresses.append(addr)
        if not addresses:
            raise Exception(f"No healthy instances for {service_name}")
        return addresses
    except Exception as e:
        logger.error(f"[facade] Consul discovery error for {service_name}: {e}")
        raise HTTPException(status_code=503, detail=f"Cannot resolve {service_name}")


def pick_random(service_name: str) -> str:
    return random.choice(get_service_addresses(service_name))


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
                url=f"{MY_ADDRESS}/health",
                interval="10s",
                timeout="5s"
            )
        )
        logger.info(f"Registered in Consul: {service_id}")
    except Exception as e:
        logger.error(f"Consul registration failed: {e}")


@app.on_event("startup")
def startup_event():
    global hz_client, mq

    HZ_SERVERS = get_config("hazelcast/servers", "hazelcast1:5701,hazelcast2:5701,hazelcast3:5701").split(",")
    CLUSTER_NAME = get_config("hazelcast/cluster_name", "dev")
    QUEUE_NAME = get_config("queue/name", "counter-queue")

    hz_client = hazelcast.HazelcastClient(
        cluster_members=HZ_SERVERS,
        cluster_name=CLUSTER_NAME
    )
    mq = hz_client.get_queue(QUEUE_NAME).blocking()
    logger.info(f"[facade] Connected to Hazelcast Queue '{QUEUE_NAME}'")

    register_in_consul()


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


@app.get("/balance/{user_id}")
def get_balance(user_id: str):
    try:
        counter_url = pick_random("counter-service")
        r = httpx.get(f"{counter_url}/user/{user_id}", timeout=5)
        return r.json()
    except Exception as e:
        logger.error(f"[facade] Counter-service unreachable: {e}")
        return {"user_id": user_id, "balance": None, "error": str(e)}


@app.get("/health")
def health_check():
    return {"status": "healthy", "service": SERVICE_NAME}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
