#!/usr/bin/env python3
import aiohttp
import asyncio
import time
import sys
from multiprocessing import Process
import requests  # для reset

facade_url = "http://localhost:8000"

async def send_requests(session, user_id, num_requests, amount=1.0):
    sem = asyncio.Semaphore(10)
    tasks = []

    async def post_with_retry(payload, retries=3):
        async with sem:
            for attempt in range(retries):
                try:
                    async with session.post(f"{facade_url}/transaction", json=payload, timeout=10) as resp:
                        if resp.status == 200:
                            return await resp.json()
                        else:
                            print(f"Retry {attempt+1} for {user_id}: status {resp.status}")
                            await asyncio.sleep(0.5 * (2 ** attempt))  # exponential backoff
                except Exception as e:
                    print(f"Error on attempt {attempt+1}: {e}")
                    await asyncio.sleep(0.5 * (2 ** attempt))
            raise Exception("Max retries exceeded")

    for _ in range(num_requests):
        payload = {"user_id": user_id, "amount": amount}
        tasks.append(post_with_retry(payload))

    responses = await asyncio.gather(*tasks, return_exceptions=True)
    errors = [r for r in responses if isinstance(r, Exception)]
    if errors:
        print(f"Client {user_id}: {len(errors)} errors out of {num_requests}")
    return len(errors)

def run_client(user_id, num_requests, scenario):
    async def worker():
        async with aiohttp.ClientSession() as session:
            start = time.perf_counter()
            errors = await send_requests(session, user_id, num_requests)
            elapsed = time.perf_counter() - start
            print(f"Client {user_id} → {num_requests} req in {elapsed:.2f} s ({num_requests / elapsed:.1f} req/s, errors: {errors})")

    asyncio.run(worker())

def get_stats_with_retry(url, retries=5):
    import time
    for i in range(retries):
        try:
            resp = requests.get(url, timeout=5)
            if resp.status_code == 200 and resp.text:
                return resp.json()
            else:
                print(f"Stats retry {i+1}: empty or bad status {resp.status_code}")
        except Exception as e:
            print(f"Stats retry {i+1}: {e}")
        time.sleep(1)
    return {}

if __name__ == "__main__":
    if len(sys.argv) < 4:
        print("Usage: python client.py <scenario> <num_clients> <requests_per_client>")
        sys.exit(1)

    scenario = int(sys.argv[1])
    num_clients = int(sys.argv[2])
    num_requests = int(sys.argv[3])

    try:
        requests.post(f"{facade_url}/stats/reset", timeout=5)
    except Exception as e:
        print("Reset failed:", e)

    processes = []
    start_total = time.perf_counter()

    if scenario == 1:
        for i in range(num_clients):
            user = f"user_{i}"
            p = Process(target=run_client, args=(user, num_requests, scenario))
            processes.append(p)
            p.start()
    elif scenario == 2:
        shared_user = "shared_100k_test"
        for i in range(num_clients):
            p = Process(target=run_client, args=(shared_user, num_requests, scenario))
            processes.append(p)
            p.start()

    for p in processes:
        p.join()

    total_time = time.perf_counter() - start_total
    total_req = num_clients * num_requests
    print("\n" + "="*60)
    print(f"Total: {total_req:,} req in {total_time:.2f} s")
    print(f"Overall RPS: {total_req / total_time:.0f}")

    if scenario == 1:
        for i in range(num_clients):
            r = requests.get(f"{facade_url}/user/user_{i}").json()
            print(f"user_{i}: balance {r.get('balance', 'error')}")
    else:
        r = requests.get(f"{facade_url}/user/shared_100k_test").json()
        print(f"Shared balance: {r.get('balance', 'error')}")
        print(f"Expected: {total_req}")

    time.sleep(2)
    stats = requests.get(f"{facade_url}/stats").json()
