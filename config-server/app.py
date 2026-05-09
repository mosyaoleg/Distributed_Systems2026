import os
import logging
from fastapi import FastAPI
from collections import defaultdict

app = FastAPI()
logger = logging.getLogger("config-server")
logging.basicConfig(level=logging.INFO)

registry: dict[str, list[str]] = defaultdict(list)

@app.post("/register")
def register(service_name: str, address: str):
    if address not in registry[service_name]:
        registry[service_name].append(address)
    logger.info(f"Registered {service_name} at {address}. All: {registry[service_name]}")
    return {"status": "registered", "service": service_name, "address": address}

@app.get("/services/{service_name}")
def get_services(service_name: str):
    addresses = registry.get(service_name, [])
    return {"service": service_name, "addresses": addresses}

@app.get("/health")
def health():
    return {"status": "ok", "registry": dict(registry)}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
