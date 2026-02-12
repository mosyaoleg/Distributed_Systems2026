from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Dict
import threading

app = FastAPI(title="Counter Service")

class Update(BaseModel):
    transaction_id: str
    user_id: str
    amount: float

balances: Dict[str, float] = {}
lock = threading.Lock()

@app.post("/update")
def update_balance(upd: Update):
    with lock:
        if upd.user_id not in balances:
            balances[upd.user_id] = 0.0
        balances[upd.user_id] += upd.amount
        new_bal = balances[upd.user_id]
    print(f"COUNTER → {upd.user_id} balance now {new_bal:.2f}")
    return {"balance": new_bal}

@app.get("/balance/{user_id}")
def get_balance(user_id: str):
    with lock:
        if user_id not in balances:
            raise HTTPException(404, "User not found")
        return {"balance": balances[user_id]}

@app.get("/balances")
def get_all_balances():
    with lock:
        return {"balances": {k: round(v, 2) for k,v in balances.items()}}

@app.post("/reset")
def reset_balances():
    with lock:
        balances.clear()
    return {"status": "balances reset"}
