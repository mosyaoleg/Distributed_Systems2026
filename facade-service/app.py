from typing import Optional
import os
import random
import uuid
import requests
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import logging

app = FastAPI()
logger = logging.getLogger("facade-service")
logging.basicConfig(level=logging.INFO)

LOGGING_URLS = os.getenv("LOGGING_SERVICES",
                         "http://logging-service:8000").split(",")

COUNTER_URL = "http://counter-service:8000"

def call_logging(method:str, endpoint: str, json_data=None, retries: int = 3):
    urls = LOGGING_URLS[:]
    random.shuffle(urls)

    for attempt in range(retries):
        for url in urls:
            full_url = f"{url.rstrip('/')}{endpoint}"
            try:
                response = requests.request(
                    method=method,
                    url=full_url,
                    json=json_data,
                    timeout=3
                )
                if response.status_code < 400:
                    logger.info(f" Logging call to {full_url} succeeded")
                    return response
                else:
                    logger.warning(f" Logging {full_url} rettturned {response.status_code}")
            except requests.exceptions.RequestException as e:
                logger.warning(f" Logging {url} unavailable: {e}")
                continue

        logger.warning(f"Attempt {attempt+1}/{retries} failed for all logging instances")

    raise HTTPException(status_code=503, detail="All logging-service instances are unavailable")

class Transaction(BaseModel):
    user_id: str
    amount: float
    msg: Optional[str] = None

@app.post("/transaction")
def create_transaction(tx: Transaction):
    transaction_id = str(uuid.uuid4().int)[:16]

    log_msg = f"msg-{transaction_id[:6]}-{tx.user_id}-{tx.amount}"
    call_logging("POST", "/log", {"uuid": transaction_id, "msg": log_msg})

    counter_resp = requests.post(
        f"{COUNTER_URL}/transaction",
        json={"user_id": tx.user_id, "amount": tx.amount},
        timeout=3
    )
    counter_resp.raise_for_status()
    result = counter_resp.json()

    logger.info(f"Transaction {transaction_id} processed. Balance: {result['balance']}")
    return {
        "transaction_id": transaction_id,
        "balance": result["balance"]
    }

@app.get("/logs")
def get_all_logs():
    resp = call_logging("GET", "/logs")
    return resp.json()

@app.get("/user/{user_id}")
def get_user(user_id: str):
    resp = requests.get(f"{COUNTER_URL}/user/{user_id}", timeout=3)
    resp.raise_for_status()
    return resp.json()

@app.get("/stats")
def get_stats():
    resp = requests.get(f"{COUNTER_URL}/stats", timeout=3)
    resp.raise_for_status()
    return resp.json()

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
