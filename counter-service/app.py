import os
import consul
import time
import json
import threading
import logging
import hazelcast
import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from consul_client import get_consul_client, get_config

app = FastAPI()
logger = logging.getLogger("counter-service")
logging.basicConfig(level=logging.INFO)

MY_ADDRESS = os.getenv("MY_ADDRESS", "http://counter-service:8000")
SERVICE_NAME = os.getenv("SERVICE_NAME", "counter-service")

conn = None


def get_balance_db(user_id: str) -> float:
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT balance FROM balances WHERE user_id = %s", (user_id,))
        row = cur.fetchone()
        if row is None:
            cur.execute(
                "INSERT INTO balances (user_id, balance) VALUES (%s, 0.0) ON CONFLICT DO NOTHING",
                (user_id,)
            )
            return 0.0
        return row["balance"]


def update_balance_db(user_id: str, amount: float) -> float:
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""
            INSERT INTO balances (user_id, balance)
            VALUES (%s, %s)
            ON CONFLICT (user_id)
            DO UPDATE SET balance = balances.balance + %s
            RETURNING balance
        """, (user_id, amount, amount))
        return cur.fetchone()["balance"]


def consume_queue():
    logger.info("[counter] Starting Hazelcast MQ Consumer...")
    try:
        HZ_SERVERS = get_config("hazelcast/servers", 
                               "hazelcast1:5701,hazelcast2:5701,hazelcast3:5701").split(",")
        CLUSTER_NAME = get_config("hazelcast/cluster_name", "dev")
        QUEUE_NAME = get_config("queue/name", "counter-queue")

        hz = hazelcast.HazelcastClient(
            cluster_members=HZ_SERVERS,
            cluster_name=CLUSTER_NAME
        )
        queue = hz.get_queue(QUEUE_NAME).blocking()
        logger.info(f"[counter] Successfully connected to queue '{QUEUE_NAME}'. Waiting for messages...")

        while True:
            try:
                raw_message = queue.take()
                tx = json.loads(raw_message)
                user_id = tx["user_id"]
                amount = float(tx["amount"])
                logger.info(f"[counter] CONSUMED from MQ → user={user_id}, amount={amount}, msg={tx.get('msg')}")

                new_balance = update_balance_db(user_id, amount)
                logger.info(f"[counter] Balance updated successfully: {user_id} → {new_balance}")
            except Exception as e:
                logger.error(f"[counter] Error processing message: {e}")
                time.sleep(1)
    except Exception as e:
        logger.error(f"[counter] Failed to connect to Hazelcast: {e}")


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
    global conn
    for attempt in range(1, 11):
        try:
            conn = psycopg2.connect(
                host=os.getenv("DB_HOST", "postgres"),
                port=os.getenv("DB_PORT", "5432"),
                dbname=os.getenv("DB_NAME", "counterdb"),
                user=os.getenv("DB_USER", "counteruser"),
                password=os.getenv("DB_PASSWORD", "counterpass")
            )
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS balances (
                        user_id VARCHAR(255) PRIMARY KEY,
                        balance DOUBLE PRECISION DEFAULT 0.0
                    );
                """)
            logger.info("PostgreSQL connected and table 'balances' ready")
            break
        except Exception as e:
            logger.warning(f"DB connection attempt {attempt}/10 failed: {e}")
            time.sleep(3)

    register_in_consul()
    threading.Thread(target=consume_queue, daemon=True).start()


@app.on_event("shutdown")
def shutdown_event():
    global conn
    if conn:
        conn.close()
        logger.info("PostgreSQL connection closed")


@app.get("/user/{user_id}")
def get_user_balance(user_id: str):
    if conn is None:
        raise HTTPException(status_code=500, detail="Database not connected")
    balance = get_balance_db(user_id)
    return {"user_id": user_id, "balance": balance}


@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "service": SERVICE_NAME,
        "instance": os.getenv("HOSTNAME", "unknown")
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
