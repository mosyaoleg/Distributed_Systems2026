import consul
import os
import logging
from functools import lru_cache

logger = logging.getLogger(__name__)

def get_consul_client():
    return consul.Consul(
        host=os.getenv("CONSUL_HOST", "consul"),
        port=8500
    )

@lru_cache(maxsize=32)
def get_config(key: str, default=None):
    try:
        c = get_consul_client()
        index, data = c.kv.get(key)
        if data and data.get('Value'):
            value = data['Value'].decode('utf-8')
            logger.info(f"[Consul KV] {key} = {value}")
            return value
        logger.warning(f"[Consul KV] Key '{key}' not found, using default: {default}")
        return default
    except Exception as e:
        logger.error(f"[Consul KV] Error getting key '{key}': {e}")
        return default
