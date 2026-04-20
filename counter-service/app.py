import os
import uuid
from fastapi import FastAPI, HTTPException
import psycopg2
from psycopg2.extras import RealDictCursor
from pydantic import BaseModel
import logging

app = FastAPI()
logger = logging.getLogger("counter-service")
logging.basicConfig(level=logging.INFO)

conn = None

class Transaction(BaseModel):
    user_id: str
    amount: float

@app.on_event("startup")
def startup_event():
    global conn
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

@app.on_event("shutdown")
def shutdown_event():
    global conn
    if conn:
        conn.close()
        logger.info("PostgreSQL connection closed")

def get_balance(user_id: str) -> float:
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("SELECT balance FROM balances WHERE user_id = %s", (user_id,))
        row = cur.fetchone()
        if row is None:
            cur.execute("INSERT INTO balances (user_id, balance) VALUES (%s, 0.0) ON CONFLICT DO NOTHING", (user_id,))
            return 0.0
        return row["balance"]

def update_balance(user_id: str, amount: float) -> float:
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute("""
            INSERT INTO balances (user_id, balance)
            VALUES (%s, %s)
            ON CONFLICT (user_id)
            DO UPDATE SET balance = balances.balance + %s
            RETURNING balance
        """, (user_id, amount, amount))
        new_balance = cur.fetchone()["balance"]
        return new_balance

@app.post("/transaction")
def process_transaction(tx: Transaction):
    if conn is None:
        raise HTTPException(status_code=500, detail="Database not connected")

    transaction_id = str(uuid.uuid4().int)[:16]
    new_balance = update_balance(tx.user_id, tx.amount)

    logger.info(f"Transaction processed for {tx.user_id}: +{tx.amount} -> balance={new_balance}")
    return {"transaction_id": transaction_id, "balance": new_balance}

@app.get("/user/{user_id}")
def get_user_balance(user_id: str):
    if conn is None:
        raise HTTPException(status_code=500, detail="Database not connected")
    balance = get_balance(user_id)
    return {"user_id": user_id, "balance": balance}

@app.get("/stats")
def get_stats():
    if conn is None:
        raise HTTPException(status_code=500, detail="Database not connected")
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) as users, SUM(balance) as total_balance FROM balances")
        row = cur.fetchone()
    return {
        "total_users": row[0],
        "total_balance": row[1] or 0.0
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
