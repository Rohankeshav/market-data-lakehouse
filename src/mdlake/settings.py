"""Connection settings, read from environment variables with local-development defaults.

The defaults match docker-compose.yml, so nothing needs configuring to run locally.
"""

import os

DEFAULT_BOOTSTRAP_SERVERS = "localhost:19092"
DEFAULT_TOPIC = "trades.raw"


def bootstrap_servers() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS)


def trades_topic() -> str:
    return os.environ.get("TRADES_TOPIC", DEFAULT_TOPIC)


def lake_root() -> str:
    return os.environ.get("LAKE_ROOT", "data/lake")
