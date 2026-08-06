from __future__ import annotations

import asyncio
import time

import pytest

from app.backends import MemoryBackend
from app.config import Settings
from app.models import Order, OrderItem, OrderStatus
from app.worker import ProcessingError, WorkerPool, process_order


def make_order(total_cents: int = 100) -> Order:
    return Order(
        customer_id="cust-1",
        items=[OrderItem(sku="A", quantity=1, unit_price_cents=total_cents)],
        total_cents=total_cents,
    )


async def drain(backend: MemoryBackend, order_id: str, timeout: float = 5.0) -> Order:
    """Wait until an order reaches a terminal state."""
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        order = await backend.get(order_id)
        if order and order.status in (OrderStatus.COMPLETED, OrderStatus.FAILED):
            return order
        await asyncio.sleep(0.01)
    raise AssertionError(f"order {order_id} did not settle within {timeout}s")


class TestProcessOrder:
    async def test_succeeds_for_a_valid_order(self, settings: Settings):
        await process_order(make_order(), settings)

    async def test_rejects_non_positive_totals(self, settings: Settings):
        with pytest.raises(ProcessingError, match="positive"):
            await process_order(make_order(total_cents=0), settings)

    async def test_always_fails_when_failure_rate_is_one(self, settings: Settings):
        always_fail = settings.model_copy(update={"failure_rate": 1.0})
        with pytest.raises(ProcessingError, match="simulated"):
            await process_order(make_order(), always_fail)

    async def test_respects_configured_processing_time(self, settings: Settings):
        slow = settings.model_copy(update={"process_time_ms": 40.0, "process_time_jitter_ms": 0.0})
        started = time.perf_counter()
        await process_order(make_order(), slow)
        assert time.perf_counter() - started >= 0.03

    async def test_negative_jitter_cannot_produce_a_negative_sleep(self, settings: Settings):
        jittery = settings.model_copy(
            update={"process_time_ms": 1.0, "process_time_jitter_ms": 1000.0}
        )
        await process_order(make_order(), jittery)  # would raise on a negative delay


class TestWorkerPool:
    async def test_processes_a_queued_order_to_completion(self, settings: Settings):
        backend = MemoryBackend(settings)
        pool = WorkerPool(backend, settings)
        await pool.start()
        try:
            order = make_order()
            await backend.save(order)
            await backend.enqueue(order)
            settled = await drain(backend, order.order_id)
            assert settled.status is OrderStatus.COMPLETED
            assert settled.attempts == 1
            assert settled.error is None
        finally:
            await pool.stop()

    async def test_retries_then_gives_up_after_max_attempts(self, settings: Settings):
        failing = settings.model_copy(update={"failure_rate": 1.0, "max_attempts": 3})
        backend = MemoryBackend(failing)
        pool = WorkerPool(backend, failing)
        await pool.start()
        try:
            order = make_order()
            await backend.save(order)
            await backend.enqueue(order)
            settled = await drain(backend, order.order_id)
            assert settled.status is OrderStatus.FAILED
            assert settled.attempts == 3
            assert "simulated" in settled.error
        finally:
            await pool.stop()

    async def test_invalid_order_fails_without_infinite_retry(self, settings: Settings):
        one_shot = settings.model_copy(update={"max_attempts": 1})
        backend = MemoryBackend(one_shot)
        pool = WorkerPool(backend, one_shot)
        await pool.start()
        try:
            order = make_order(total_cents=0)
            order.total_cents = 0
            await backend.save(order)
            await backend.enqueue(order)
            settled = await drain(backend, order.order_id)
            assert settled.status is OrderStatus.FAILED
            assert settled.attempts == 1
        finally:
            await pool.stop()

    async def test_drains_a_backlog_across_workers(self, settings: Settings):
        many = settings.model_copy(update={"worker_concurrency": 4})
        backend = MemoryBackend(many)
        pool = WorkerPool(backend, many)
        await pool.start()
        try:
            orders = [make_order() for _ in range(50)]
            for order in orders:
                await backend.save(order)
                await backend.enqueue(order)
            settled = [await drain(backend, o.order_id) for o in orders]
            assert all(o.status is OrderStatus.COMPLETED for o in settled)
            assert await backend.depth() == 0
        finally:
            await pool.stop()

    async def test_start_and_stop_toggle_running_state(self, settings: Settings):
        pool = WorkerPool(MemoryBackend(settings), settings)
        assert pool.running is False
        await pool.start()
        assert pool.running is True
        await pool.stop()
        assert pool.running is False

    async def test_stop_is_safe_while_workers_are_idle(self, settings: Settings):
        pool = WorkerPool(MemoryBackend(settings), settings)
        await pool.start()
        await asyncio.sleep(0.05)
        await pool.stop()
