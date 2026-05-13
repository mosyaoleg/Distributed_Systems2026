import consul
import time

print("Initializing Consul KV configuration...")

c = consul.Consul(host="localhost", port=8500)

configs = {
    "hazelcast/cluster_name": "dev",
    "hazelcast/servers": "hazelcast1:5701,hazelcast2:5701,hazelcast3:5701",
    "queue/name": "counter-queue",
    "app/environment": "development"
}

for key, value in configs.items():
    c.kv.put(key, value)
    print(f"Set {key} = {value}")

print("\nConsul KV initialization completed!")
