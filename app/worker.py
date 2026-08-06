"""The worker pool that drains the order queue.

Workers are plain asyncio tasks competing on the same queue, so the unit of
scale is "one more worker coroutine" inside a process and "one more worker
container" across the cluster; neither requires code changes.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time

from . import metrics
from .backends import Backend, QueueMessage
from .config import Settings
from .logging_conf import order_id_var
from .models import Order, OrderStatus

logger = logging.getLogger(__name__)


class ProcessingError(Exception):
    """A downstream step failed; the order may be retried."""


async def process_order(order: Order, settings: Settings) -> None:
    """Stand-in for the real pipeline (payment auth, inventory, fulfilment).

    Sleeping rather than burning CPU is deliberate: the harness is there to
    measure the service's queueing and concurrency behaviour, and a sleep models
    a downstream I/O call more honestly than a busy loop would.
    """
    if order.total_cents <= 0:
        raise ProcessingError("order total must be positive")

    delay_ms = settings.process_time_ms
    if settings.process_time_jitter_ms > 0:
        delay_ms += random.uniform(-1, 1) * settings.process_time_jitter_ms
    await asyncio.sleep(max(0.0, delay_ms) / 1000.0)

    if settings.failure_rate > 0 and random.random() < settings.failure_rate:
        raise ProcessingError("simulated downstream failure")


class WorkerPool:
    def __init__(self, backend: Backend, settings: Settings) -> None:
        self._backend = backend
        self._settings = settings
        self._tasks: list[asyncio.Task[None]] = []
        self._stopping = asyncio.Event()

    @property
    def running(self) -> bool:
        return bool(self._tasks) and not self._stopping.is_set()

    async def start(self) -> None:
        self._stopping.clear()
        self._tasks = [
            asyncio.create_task(self._run(worker_id), name=f"order-worker-{worker_id}")
            for worker_id in range(self._settings.worker_concurrency)
        ]
        self._tasks.append(asyncio.create_task(self._report_depth(), name="queue-depth-reporter"))
        metrics.worker_pool_size.set(self._settings.worker_concurrency)
        metrics.order_queue_capacity.set(self._settings.queue_max_size)
        logger.info("worker pool started", extra={"workers": self._settings.worker_concurrency})

    async def stop(self) -> None:
        self._stopping.set()
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        metrics.worker_pool_size.set(0)
        metrics.worker_busy.set(0)
        logger.info("worker pool stopped")

    async def _report_depth(self) -> None:
        """Keep the saturation gauge fresh even while the queue is idle."""
        while not self._stopping.is_set():
            try:
                metrics.order_queue_depth.set(await self._backend.depth())
            except Exception:  # pragma: no cover - transport hiccup
                logger.warning("failed to sample queue depth", exc_info=True)
            await asyncio.sleep(1.0)

    async def _run(self, worker_id: int) -> None:
        while not self._stopping.is_set():
            try:
                message = await self._backend.dequeue(timeout=1.0)
            except asyncio.CancelledError:
                raise
            except Exception:  # pragma: no cover - transport hiccup
                logger.warning("dequeue failed", exc_info=True, extra={"worker": worker_id})
                await asyncio.sleep(0.5)
                continue

            if message is None:
                continue

            try:
                await self._handle(message, worker_id)
            except asyncio.CancelledError:
                raise
            except Exception:  # pragma: no cover - defensive
                logger.error("worker loop error", exc_info=True, extra={"worker": worker_id})

    async def _handle(self, message: QueueMessage, worker_id: int) -> None:
        order = message.order
        token = order_id_var.set(order.order_id)
        metrics.worker_busy.inc()
        metrics.order_queue_wait_seconds.observe(message.wait_seconds)
        started = time.perf_counter()

        try:
            order.attempts += 1
            order.touch(OrderStatus.PROCESSING)
            await self._backend.save(order)

            try:
                await process_order(order, self._settings)
            except ProcessingError as exc:
                await self._on_failure(order, exc)
                return

            order.touch(OrderStatus.COMPLETED)
            await self._backend.save(order)
            metrics.orders_processed_total.labels(result="completed").inc()
            logger.info(
                "order completed",
                extra={
                    "worker": worker_id,
                    "attempts": order.attempts,
                    "queue_wait_ms": round(message.wait_seconds * 1000, 3),
                    "total_cents": order.total_cents,
                },
            )
        finally:
            metrics.order_processing_duration_seconds.observe(time.perf_counter() - started)
            metrics.worker_busy.dec()
            order_id_var.reset(token)

    async def _on_failure(self, order: Order, exc: Exception) -> None:
        if order.attempts < self._settings.max_attempts:
            order.touch(OrderStatus.PENDING, error=str(exc))
            await self._backend.save(order)
            await self._backend.enqueue(order)
            metrics.orders_processed_total.labels(result="retried").inc()
            logger.warning(
                "order failed, requeued",
                extra={"attempts": order.attempts, "reason": str(exc)},
            )
            return

        order.touch(OrderStatus.FAILED, error=str(exc))
        await self._backend.save(order)
        metrics.orders_processed_total.labels(result="failed").inc()
        logger.error(
            "order failed permanently",
            extra={"attempts": order.attempts, "reason": str(exc)},
        )
