"""Queue + order-store backends.

Two interchangeable implementations sit behind one protocol:

* ``MemoryBackend`` keeps the queue and the order store in the process. It is
  what tests and single-node development use.
* ``RedisBackend`` puts both in Redis, so any number of API replicas and worker
  replicas can share one pipeline. This is what makes the service horizontally
  scalable: the API pods are stateless producers, the worker pods are
  competing consumers on the same list.

Both are async and expose exactly the same surface, so ``worker.py`` and
``main.py`` never branch on the backend in use.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Protocol

from .config import Settings
from .models import Order


class QueueFull(Exception):
    """Raised when the queue is at capacity and the API should shed load."""


@dataclass(frozen=True)
class QueueMessage:
    order: Order
    enqueued_at: float

    def to_json(self) -> str:
        return json.dumps({"order": self.order.model_dump(), "enqueued_at": self.enqueued_at})

    @classmethod
    def from_json(cls, raw: str | bytes) -> QueueMessage:
        payload = json.loads(raw)
        return cls(order=Order(**payload["order"]), enqueued_at=payload["enqueued_at"])

    @property
    def wait_seconds(self) -> float:
        return max(0.0, time.time() - self.enqueued_at)


class Backend(Protocol):
    name: str

    async def start(self) -> None: ...
    async def close(self) -> None: ...
    async def healthy(self) -> bool: ...

    async def enqueue(self, order: Order) -> None:
        """Append an order to the queue. Raises :class:`QueueFull` at capacity."""

    async def dequeue(self, timeout: float) -> QueueMessage | None:
        """Pop the oldest order, or return ``None`` if none arrived in time."""

    async def save(self, order: Order) -> None: ...
    async def get(self, order_id: str) -> Order | None: ...
    async def depth(self) -> int: ...

    async def claim_idempotency_key(self, key: str, order_id: str) -> str | None:
        """Reserve ``key`` for ``order_id``.

        Returns ``None`` when the key was free (the caller owns it), or the
        order id that already holds it.
        """


class MemoryBackend:
    """In-process backend. Not shared between replicas."""

    name = "memory"

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._queue: asyncio.Queue[str] = asyncio.Queue(maxsize=settings.queue_max_size)
        self._orders: OrderedDict[str, Order] = OrderedDict()
        self._idempotency: OrderedDict[str, str] = OrderedDict()
        self._lock = asyncio.Lock()

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        return None

    async def healthy(self) -> bool:
        return True

    async def enqueue(self, order: Order) -> None:
        try:
            self._queue.put_nowait(QueueMessage(order=order, enqueued_at=time.time()).to_json())
        except asyncio.QueueFull as exc:  # pragma: no cover - exercised via API test
            raise QueueFull(f"queue at capacity ({self._settings.queue_max_size})") from exc

    async def dequeue(self, timeout: float) -> QueueMessage | None:
        try:
            raw = await asyncio.wait_for(self._queue.get(), timeout=timeout)
        except TimeoutError:
            return None
        return QueueMessage.from_json(raw)

    async def save(self, order: Order) -> None:
        async with self._lock:
            self._orders[order.order_id] = order.model_copy(deep=True)
            self._orders.move_to_end(order.order_id)
            while len(self._orders) > self._settings.memory_store_max_orders:
                self._orders.popitem(last=False)

    async def get(self, order_id: str) -> Order | None:
        order = self._orders.get(order_id)
        return order.model_copy(deep=True) if order else None

    async def depth(self) -> int:
        return self._queue.qsize()

    async def claim_idempotency_key(self, key: str, order_id: str) -> str | None:
        async with self._lock:
            existing = self._idempotency.get(key)
            if existing is not None:
                return existing
            self._idempotency[key] = order_id
            while len(self._idempotency) > self._settings.memory_store_max_orders:
                self._idempotency.popitem(last=False)
            return None


class RedisBackend:
    """Shared backend: a Redis list for the queue, keys for the order store."""

    name = "redis"

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._redis = None  # type: ignore[var-annotated]

    @property
    def _client(self):
        if self._redis is None:  # pragma: no cover - guarded by start()
            raise RuntimeError("RedisBackend.start() was not awaited")
        return self._redis

    async def start(self) -> None:
        from redis.asyncio import Redis  # imported lazily: optional dependency

        self._redis = Redis.from_url(
            self._settings.redis_url, decode_responses=True, health_check_interval=10
        )
        await self._redis.ping()

    async def close(self) -> None:
        if self._redis is not None:
            await self._redis.aclose()
            self._redis = None

    async def healthy(self) -> bool:
        try:
            return bool(await self._client.ping())
        except Exception:
            return False

    def _order_key(self, order_id: str) -> str:
        return f"orders:record:{order_id}"

    def _idempotency_key(self, key: str) -> str:
        return f"orders:idem:{key}"

    async def enqueue(self, order: Order) -> None:
        queue = self._settings.queue_name
        # LLEN then LPUSH is not atomic, but the bound only needs to be
        # approximate: it exists to shed load, not to be an exact semaphore.
        if await self._client.llen(queue) >= self._settings.queue_max_size:
            raise QueueFull(f"queue at capacity ({self._settings.queue_max_size})")
        await self._client.lpush(
            queue, QueueMessage(order=order, enqueued_at=time.time()).to_json()
        )

    async def dequeue(self, timeout: float) -> QueueMessage | None:
        # BRPOP blocks in Redis rather than polling, so idle workers cost nothing.
        result = await self._client.brpop(self._settings.queue_name, timeout=max(1, int(timeout)))
        if result is None:
            return None
        _, raw = result
        return QueueMessage.from_json(raw)

    async def save(self, order: Order) -> None:
        await self._client.set(
            self._order_key(order.order_id),
            order.model_dump_json(),
            ex=self._settings.order_ttl_seconds,
        )

    async def get(self, order_id: str) -> Order | None:
        raw = await self._client.get(self._order_key(order_id))
        return Order.model_validate_json(raw) if raw else None

    async def depth(self) -> int:
        return int(await self._client.llen(self._settings.queue_name))

    async def claim_idempotency_key(self, key: str, order_id: str) -> str | None:
        # SET NX makes the claim atomic across replicas.
        claimed = await self._client.set(
            self._idempotency_key(key), order_id, nx=True, ex=self._settings.order_ttl_seconds
        )
        if claimed:
            return None
        return await self._client.get(self._idempotency_key(key))


def build_backend(settings: Settings) -> Backend:
    if settings.backend == "redis":
        return RedisBackend(settings)
    return MemoryBackend(settings)
