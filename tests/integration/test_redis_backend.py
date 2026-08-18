"""Redis-backed integration tests.

Skipped unless a real Redis is reachable (``RUN_REDIS_TESTS=1``), which is how
CI runs them against the ``redis:7-alpine`` service container. They cover the
path that the unit tests can only fake: two independent backend instances —
standing in for two replicas — sharing one queue and one order store.
"""

from __future__ import annotations

import asyncio
import os

import pytest

from app.backends import QueueFull, RedisBackend
from app.config import Settings
from app.models import Order, OrderItem, OrderStatus
from app.worker import WorkerPool

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_REDIS_TESTS") != "1",
    reason="set RUN_REDIS_TESTS=1 (and run a Redis) to enable",
)

REDIS_URL = os.environ.get("OPS_REDIS_URL", "redis://localhost:6379/0")


def make_order(customer: str = "cust-1") -> Order:
    return Order(
        customer_id=customer,
        items=[OrderItem(sku="A", quantity=1, unit_price_cents=100)],
        total_cents=100,
    )


@pytest.fixture
async def redis_settings(request):
    # A queue name per test keeps parallel or repeated runs from colliding.
    return Settings(
        backend="redis",
        redis_url=REDIS_URL,
        queue_name=f"test:orders:{request.node.name}",
        queue_max_size=50,
        worker_concurrency=4,
        process_time_ms=1.0,
        process_time_jitter_ms=0.0,
        log_level="WARNING",
    )


@pytest.fixture
async def redis_backend(redis_settings):
    backend = RedisBackend(redis_settings)
    await backend.start()
    await backend._client.delete(redis_settings.queue_name)
    yield backend
    await backend._client.delete(redis_settings.queue_name)
    await backend.close()


async def test_ping_reports_healthy(redis_backend):
    assert await redis_backend.healthy() is True


async def test_queue_is_fifo_across_two_backend_instances(redis_settings, redis_backend):
    """Producer and consumer are separate objects, as they are separate pods."""
    consumer = RedisBackend(redis_settings)
    await consumer.start()
    try:
        orders = [make_order(f"cust-{i}") for i in range(10)]
        for order in orders:
            await redis_backend.enqueue(order)
        assert await consumer.depth() == 10

        received = [(await consumer.dequeue(timeout=2)).order.customer_id for _ in orders]
        assert received == [o.customer_id for o in orders]
    finally:
        await consumer.close()


async def test_order_store_is_shared(redis_settings, redis_backend):
    reader = RedisBackend(redis_settings)
    await reader.start()
    try:
        order = make_order()
        await redis_backend.save(order)
        loaded = await reader.get(order.order_id)
        assert loaded is not None and loaded.total_cents == 100
    finally:
        await reader.close()


async def test_idempotency_claim_is_atomic_across_instances(redis_settings, redis_backend):
    other = RedisBackend(redis_settings)
    await other.start()
    key = f"test-idem-{id(redis_settings)}"
    try:
        results = await asyncio.gather(
            redis_backend.claim_idempotency_key(key, "order-a"),
            other.claim_idempotency_key(key, "order-b"),
        )
        assert results.count(None) == 1
        assert {r for r in results if r} <= {"order-a", "order-b"}
    finally:
        await other._client.delete(other._idempotency_key(key))
        await other.close()


async def test_capacity_is_enforced(redis_settings, redis_backend):
    for _ in range(redis_settings.queue_max_size):
        await redis_backend.enqueue(make_order())
    with pytest.raises(QueueFull):
        await redis_backend.enqueue(make_order())


async def test_two_worker_pools_share_the_backlog(redis_settings, redis_backend):
    """Competing consumers: the work must be split, and every order settled once."""
    second = RedisBackend(redis_settings)
    await second.start()
    pools = [WorkerPool(redis_backend, redis_settings), WorkerPool(second, redis_settings)]
    for pool in pools:
        await pool.start()
    try:
        orders = [make_order() for _ in range(40)]
        for order in orders:
            await redis_backend.save(order)
            await redis_backend.enqueue(order)

        async def settled() -> bool:
            states = [await redis_backend.get(o.order_id) for o in orders]
            return all(s and s.status is OrderStatus.COMPLETED for s in states)

        for _ in range(200):
            if await settled():
                break
            await asyncio.sleep(0.05)

        assert await settled()
        assert await redis_backend.depth() == 0
    finally:
        for pool in pools:
            await pool.stop()
        for order in orders:
            await redis_backend._client.delete(redis_backend._order_key(order.order_id))
        await second.close()
