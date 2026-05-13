import consul
import os
import logging

logger = logging.getLogger(__name__)

def get_consul_client():
    return consul.Consul(
        host=os.getenv("CONSUL_HOST", "consul"),
        port=8500
    )
