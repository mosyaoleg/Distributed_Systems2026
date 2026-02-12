from fastapi import FastAPI
from pydantic import BaseModel
from typing import Dict, List
import threading

app = FastAPI(title="Logging Service")

class LogEntry(BaseModel):
    transaction_id: str
    user_id: str
    amount: float

db: Dict[str, LogEntry] = {}
lock = threading.Lock()

@app.post("/log")
def log(entry: LogEntry):
    with lock:
        if entry.transaction_id in db:
            return {"status": "already logged"}, 409
        db[entry.transaction_id] = entry
    print(f"LOGGED → {entry}")
    return {"status": "logged"}

@app.get("/transactions/{user_id}")
def get_user_transactions(user_id: str):
    with lock:
        txs = [e.dict() for e in db.values() if e.user_id == user_id]
    return {"transactions": txs}

@app.post("/reset")
def reset_logs():
    with lock:
        db.clear()
    return {"status": "logs reset"}
