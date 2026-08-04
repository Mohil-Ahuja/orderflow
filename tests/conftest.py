from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.backends import MemoryBackend
from app.config import Settings
from app.main import create_app


@pytest.fixture
def settings() -> Settings:
    """Fast, deterministic settings: no sleeps, no simulated failures."""
    return Settings(
        backend="memory",
        instance_id="test",
        worker_concurrency=2,
        queue_max_size=100,
        process_time_ms=0.0,
        process_time_jitter_ms=0.0,
        failure_rate=0.0,
        max_attempts=3,
        run_workers=True,
        log_level="WARNING",
    )


@pytest.fixture
def backend(settings: Settings) -> MemoryBackend:
    return MemoryBackend(settings)


@pytest.fixture
def client(settings: Settings):
    """App + running worker pool. The `with` block drives the lifespan."""
    with TestClient(create_app(settings)) as test_client:
        yield test_client


@pytest.fixture
def api_only_client(settings: Settings):
    """API with workers disabled, so queued orders stay pending."""
    with TestClient(create_app(settings.model_copy(update={"run_workers": False}))) as test_client:
        yield test_client


def sample_order(**overrides) -> dict:
    payload = {
        "customer_id": "cust-001",
        "items": [{"sku": "SKU-1", "quantity": 2, "unit_price_cents": 500}],
    }
    payload.update(overrides)
    return payload
