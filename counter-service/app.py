import os
import uuid
import json
import threading
import logging
import httpx
import hazelcast
from fastapi import FastAPI, HTTPException
import psycopg2
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel

app = FastAPI()
logger = logging.getLogger("counter-service")
logging.basicConfig(level=logging.INFO)

CONFIG_SERVER = os.getenv("CONFIG_SERVER_URL", "http://config-server:8000")
MY_ADDRESS    = os.getenv("MY_ADDRESS", "http://counter-service:8000")
HZ_SERVERS    = os.getenv("HAZELCAST_SERVERS", "hazelcast1:5701,hazelcast2:5701,hazelcast3:5701").split(",")
CLUSTER_NAME  = os.getenv("CLUSTER_NAME", "dev")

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
        hz = hazelcast.HazelcastClient(
            cluster_members=HZ_SERVERS,
            cluster_name=CLUSTER_NAME
        )
        queue = hz.get_queue("counter-queue").blocking()
        logger.info("[counter] Successfully connected to queue 'counter-queue'. Waiting for messages...")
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
                import time
                time.sleep(1)
    except Exception as e:
        logger.error(f"[counter] Failed to connect to Hazelcast: {e}")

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
            import time
            time.sleep(3)
    else:
        logger.error("Failed to connect to PostgreSQL after 10 attempts")
        raise Exception("Database unavailable")

    try:
        r = httpx.post(
            f"{CONFIG_SERVER}/register",
            params={"service_name": "counter-service", "address": MY_ADDRESS}
        )
        logger.info(f"[counter] Registered in config-server: {r.json()}")
    except Exception as e:
        logger.warning(f"[counter] Config-server registration failed: {e}")

    t = threading.Thread(target=consume_queue, daemon=True)
    t.start()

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

@app.get("/stats")
def get_stats():
    if conn is None:
        raise HTTPException(status_code=500, detail="Database not connected")
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) as users, SUM(balance) as total_balance FROM balances")
        row = cur.fetchone()
    return {"total_users": row[0], "total_balance": row[1] or 0.0}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
