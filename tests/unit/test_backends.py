from __future__ import annotations

import asyncio

import pytest

from app.backends import (
    MemoryBackend,
    QueueFull,
    QueueMessage,
    RedisBackend,
    build_backend,
)
from app.config import Settings
from app.models import Order, OrderItem, OrderStatus


def make_order(customer: str = "cust-1") -> Order:
    return Order(
        customer_id=customer,
        items=[OrderItem(sku="A", quantity=1, unit_price_cents=100)],
        total_cents=100,
    )


def test_queue_message_round_trips_through_json():
    message = QueueMessage(order=make_order(), enqueued_at=123.5)
    restored = QueueMessage.from_json(message.to_json())
    assert restored.order.order_id == message.order.order_id
    assert restored.enqueued_at == 123.5
    assert restored.order.items[0].sku == "A"


def test_queue_wait_is_never_negative():
    assert QueueMessage(order=make_order(), enqueued_at=2**40).wait_seconds == 0.0


def test_build_backend_selects_implementation():
    assert build_backend(Settings(backend="memory")).name == "memory"
    assert build_backend(Settings(backend="redis")).name == "redis"


class TestMemoryBackend:
    async def test_enqueue_dequeue_preserves_fifo_order(self, settings: Settings):
        backend = MemoryBackend(settings)
        orders = [make_order(f"cust-{i}") for i in range(5)]
        for order in orders:
            await backend.enqueue(order)

        assert await backend.depth() == 5
        received = [(await backend.dequeue(timeout=1)).order.customer_id for _ in orders]
        assert received == [o.customer_id for o in orders]
        assert await backend.depth() == 0

    async def test_dequeue_returns_none_on_timeout(self, settings: Settings):
        backend = MemoryBackend(settings)
        assert await backend.dequeue(timeout=0.05) is None

    async def test_enqueue_raises_when_full(self):
        backend = MemoryBackend(Settings(queue_max_size=2))
        await backend.enqueue(make_order())
        await backend.enqueue(make_order())
        with pytest.raises(QueueFull):
            await backend.enqueue(make_order())

    async def test_save_and_get_round_trip(self, settings: Settings):
        backend = MemoryBackend(settings)
        order = make_order()
        await backend.save(order)
        loaded = await backend.get(order.order_id)
        assert loaded is not None and loaded.order_id == order.order_id

    async def test_get_returns_none_for_unknown_id(self, settings: Settings):
        assert await MemoryBackend(settings).get("nope") is None

    async def test_stored_orders_are_copies(self, settings: Settings):
        """Mutating a returned order must not corrupt the store."""
        backend = MemoryBackend(settings)
        order = make_order()
        await backend.save(order)
        loaded = await backend.get(order.order_id)
        loaded.touch(OrderStatus.FAILED, error="local edit")
        again = await backend.get(order.order_id)
        assert again.status is OrderStatus.PENDING
        assert again.error is None

    async def test_store_evicts_oldest_beyond_cap(self):
        backend = MemoryBackend(Settings(memory_store_max_orders=3))
        orders = [make_order(f"c{i}") for i in range(5)]
        for order in orders:
            await backend.save(order)
        assert await backend.get(orders[0].order_id) is None
        assert await backend.get(orders[4].order_id) is not None

    async def test_idempotency_key_is_claimed_once(self, settings: Settings):
        backend = MemoryBackend(settings)
        assert await backend.claim_idempotency_key("k1", "order-a") is None
        assert await backend.claim_idempotency_key("k1", "order-b") == "order-a"

    async def test_concurrent_claims_yield_one_winner(self, settings: Settings):
        backend = MemoryBackend(settings)
        results = await asyncio.gather(
            *(backend.claim_idempotency_key("shared", f"order-{i}") for i in range(20))
        )
        assert results.count(None) == 1

    async def test_lifecycle_hooks_are_noops(self, settings: Settings):
        backend = MemoryBackend(settings)
        await backend.start()
        assert await backend.healthy() is True
        await backend.close()


class FakeRedis:
    """Minimal stand-in covering the commands RedisBackend uses."""

    def __init__(self) -> None:
        self.lists: dict[str, list[str]] = {}
        self.values: dict[str, str] = {}
        self.closed = False
        self.fail_ping = False

    async def ping(self) -> bool:
        if self.fail_ping:
            raise ConnectionError("redis is down")
        return True

    async def aclose(self) -> None:
        self.closed = True

    async def llen(self, key: str) -> int:
        return len(self.lists.get(key, []))

    async def lpush(self, key: str, value: str) -> int:
        self.lists.setdefault(key, []).insert(0, value)
        return len(self.lists[key])

    async def brpop(self, key: str, timeout: int):
        items = self.lists.get(key) or []
        if not items:
            return None
        return key, items.pop()

    async def set(self, key: str, value: str, ex=None, nx: bool = False):
        if nx and key in self.values:
            return None
        self.values[key] = value
        return True

    async def get(self, key: str):
        return self.values.get(key)


@pytest.fixture
def redis_backend():
    backend = RedisBackend(Settings(backend="redis", queue_max_size=3))
    fake = FakeRedis()
    backend._redis = fake
    return backend, fake


class TestRedisBackend:
    async def test_client_before_start_is_an_error(self):
        with pytest.raises(RuntimeError):
            await RedisBackend(Settings(backend="redis")).depth()

    async def test_enqueue_then_dequeue_is_fifo(self, redis_backend):
        backend, _ = redis_backend
        first, second = make_order("first"), make_order("second")
        await backend.enqueue(first)
        await backend.enqueue(second)
        assert await backend.depth() == 2
        assert (await backend.dequeue(timeout=1)).order.customer_id == "first"
        assert (await backend.dequeue(timeout=1)).order.customer_id == "second"

    async def test_dequeue_returns_none_when_empty(self, redis_backend):
        backend, _ = redis_backend
        assert await backend.dequeue(timeout=1) is None

    async def test_enqueue_sheds_load_at_capacity(self, redis_backend):
        backend, _ = redis_backend
        for _ in range(3):
            await backend.enqueue(make_order())
        with pytest.raises(QueueFull):
            await backend.enqueue(make_order())

    async def test_save_and_get_round_trip(self, redis_backend):
        backend, _ = redis_backend
        order = make_order()
        await backend.save(order)
        loaded = await backend.get(order.order_id)
        assert loaded.order_id == order.order_id
        assert await backend.get("missing") is None

    async def test_idempotency_uses_set_nx(self, redis_backend):
        backend, _ = redis_backend
        assert await backend.claim_idempotency_key("k", "order-a") is None
        assert await backend.claim_idempotency_key("k", "order-b") == "order-a"

    async def test_healthy_reflects_ping(self, redis_backend):
        backend, fake = redis_backend
        assert await backend.healthy() is True
        fake.fail_ping = True
        assert await backend.healthy() is False

    async def test_close_releases_the_client(self, redis_backend):
        backend, fake = redis_backend
        await backend.close()
        assert fake.closed is True
        await backend.close()  # idempotent
