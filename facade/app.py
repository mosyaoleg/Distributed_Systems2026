from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import aiohttp
import time
import asyncio
from typing import Dict, List, Any

app = FastAPI(title="Facade Service")

class TransactionIn(BaseModel):
    user_id: str
    amount: float

logging_url = "http://logging:8001"
counter_url = "http://counter:8002"

stats = {
    "logging_time_total": 0.0,
    "counter_time_total": 0.0,
    "requests": 0
}

timeout = aiohttp.ClientTimeout(total=10, connect=2, sock_connect=2, sock_read=5)

@app.post("/transaction")
async def create_transaction(tx: TransactionIn):
    t_id = str(int(time.time() * 1_000_000))
    payload = {"transaction_id": t_id, "user_id": tx.user_id, "amount": tx.amount}

    async with aiohttp.ClientSession(timeout=timeout) as session:
        t_log_start = time.perf_counter()
        log_task = session.post(f"{logging_url}/log", json=payload)

        t_cnt_start = time.perf_counter()
        cnt_task = session.post(f"{counter_url}/update", json=payload)

        try:
            log_resp, cnt_resp = await asyncio.gather(log_task, cnt_task)
        except asyncio.TimeoutError:
            raise HTTPException(504, "Timeout to services")

        log_time = time.perf_counter() - t_log_start
        cnt_time = time.perf_counter() - t_cnt_start

        stats["logging_time_total"] += log_time
        stats["counter_time_total"] += cnt_time
        stats["requests"] += 1

        if log_resp.status != 200 or cnt_resp.status != 200:
            raise HTTPException(500, "Internal service error")

        balance_data = await cnt_resp.json()
        return {"transaction_id": t_id, "balance": balance_data["balance"]}

@app.get("/user/{user_id}")
async def get_user(user_id: str):
    async with aiohttp.ClientSession() as session:
        cnt_fut = session.get(f"{counter_url}/balance/{user_id}")
        log_fut = session.get(f"{logging_url}/transactions/{user_id}")

        cnt_r, log_r = await asyncio.gather(cnt_fut, log_fut)

        if cnt_r.status != 200:
            raise HTTPException(404, "User not found")
        if log_r.status != 200:
            raise HTTPException(500, "Logging error")

        balance = await cnt_r.json()
        txs     = await log_r.json()
        return {"balance": balance["balance"], "transactions": txs["transactions"]}

@app.get("/accounts")
async def get_all_accounts():
    async with aiohttp.ClientSession() as session:
        r = await session.get(f"{counter_url}/balances")
        if r.status != 200:
            raise HTTPException(500, "Counter error")
        return await r.json()

@app.get("/stats")
def get_stats():
    return stats

@app.post("/stats/reset")
def reset_stats():
    stats["logging_time_total"] = 0.0
    stats["counter_time_total"] = 0.0
    stats["requests"] = 0
    return {"status": "reset"}
