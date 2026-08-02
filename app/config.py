"""Runtime configuration, loaded from environment variables."""

from __future__ import annotations

import socket
from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="OPS_", env_file=".env", extra="ignore")

    # Identity
    service_name: str = "order-processing-service"
    # Defaults to the hostname, which under Docker/Kubernetes is the container
    # or pod name — so every replica labels its logs and metrics distinctly
    # without any per-replica configuration.
    instance_id: str = Field(default_factory=socket.gethostname)
    log_level: str = "INFO"

    # Backend selection. "memory" keeps everything in-process (dev, tests, single
    # node); "redis" shares the queue and order store across replicas so the API
    # and workers can be scaled horizontally and independently.
    backend: Literal["memory", "redis"] = "memory"
    redis_url: str = "redis://localhost:6379/0"

    # Queue / worker tuning
    queue_name: str = "orders:pending"
    queue_max_size: int = 10_000
    worker_concurrency: int = 4
    # Simulated downstream work per order (payment auth, inventory reservation).
    process_time_ms: float = 25.0
    process_time_jitter_ms: float = 15.0
    # Fraction of orders that fail downstream, used to exercise error-rate panels.
    failure_rate: float = 0.0
    max_attempts: int = 3

    # Whether this process should run the in-process worker pool. Set false for
    # API-only replicas when workers run as their own deployment.
    run_workers: bool = True

    # Records kept for the order store when running on the memory backend.
    memory_store_max_orders: int = 100_000
    order_ttl_seconds: int = 3600


@lru_cache
def get_settings() -> Settings:
    return Settings()
