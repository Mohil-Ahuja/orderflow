"""FastAPI application: the stateless front half of the pipeline.

The API only validates, stores and enqueues; all real work happens in workers.
That split is what lets the API layer scale on request rate while the worker
layer scales on backlog depth.
"""

from __future__ import annotations

import logging
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from . import metrics
from .backends import Backend, QueueFull, build_backend
from .config import Settings, get_settings
from .logging_conf import configure_logging, request_id_var
from .models import HealthResponse, Order, OrderRequest, OrderResponse, OrderStatus
from .worker import WorkerPool

logger = logging.getLogger(__name__)

REQUEST_ID_HEADER = "X-Request-ID"


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings: Settings = app.state.settings
    configure_logging(settings.service_name, settings.instance_id, settings.log_level)

    backend = build_backend(settings)
    await backend.start()
    app.state.backend = backend

    metrics.service_info.info(
        {
            "service": settings.service_name,
            "instance": settings.instance_id,
            "backend": backend.name,
            "worker_concurrency": str(settings.worker_concurrency),
        }
    )
    metrics.order_queue_capacity.set(settings.queue_max_size)

    pool = WorkerPool(backend, settings)
    app.state.worker_pool = pool
    if settings.run_workers:
        await pool.start()

    logger.info(
        "service started",
        extra={"backend": backend.name, "run_workers": settings.run_workers},
    )
    try:
        yield
    finally:
        if settings.run_workers:
            await pool.stop()
        await backend.close()
        logger.info("service stopped")


def get_backend(request: Request) -> Backend:
    return request.app.state.backend


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    app = FastAPI(
        title="Scalable Order Processing Service",
        version="1.0.0",
        summary="Queue-backed order intake with Prometheus telemetry.",
        lifespan=lifespan,
    )
    app.state.settings = settings

    @app.middleware("http")
    async def observability_middleware(request: Request, call_next):
        request_id = request.headers.get(REQUEST_ID_HEADER) or uuid.uuid4().hex
        token = request_id_var.set(request_id)
        metrics.http_requests_in_progress.inc()
        started = time.perf_counter()
        status_code = 500

        try:
            response = await call_next(request)
            status_code = response.status_code
            response.headers[REQUEST_ID_HEADER] = request_id
            return response
        finally:
            elapsed = time.perf_counter() - started
            # Label by route template, not raw path, so /orders/{id} stays one
            # time series instead of one per order id.
            route = request.scope.get("route")
            path = getattr(route, "path", None) or "unmatched"
            metrics.http_request_duration_seconds.labels(request.method, path).observe(elapsed)
            metrics.http_requests_total.labels(request.method, path, str(status_code)).inc()
            metrics.http_requests_in_progress.dec()
            if path != "/metrics":
                logger.info(
                    "http request",
                    extra={
                        "method": request.method,
                        "path": path,
                        "status": status_code,
                        "duration_ms": round(elapsed * 1000, 3),
                    },
                )
            request_id_var.reset(token)

    @app.post("/orders", status_code=202, response_model=OrderResponse)
    async def submit_order(
        payload: OrderRequest,
        response: Response,
        backend: Backend = Depends(get_backend),
    ) -> OrderResponse:
        order = Order.from_request(payload)

        if payload.idempotency_key:
            existing_id = await backend.claim_idempotency_key(
                payload.idempotency_key, order.order_id
            )
            if existing_id is not None:
                existing = await backend.get(existing_id)
                if existing is not None:
                    metrics.orders_submitted_total.labels(result="duplicate").inc()
                    response.status_code = 200
                    return OrderResponse.from_order(existing)

        await backend.save(order)
        try:
            await backend.enqueue(order)
        except QueueFull as exc:
            order.touch(OrderStatus.FAILED, error=str(exc))
            await backend.save(order)
            metrics.orders_submitted_total.labels(result="rejected").inc()
            logger.warning("order rejected: queue full", extra={"order_id": order.order_id})
            # 503 + Retry-After tells load generators and clients to back off
            # rather than pile more work onto a saturated queue.
            return JSONResponse(
                status_code=503,
                content={"detail": "order queue is full, retry shortly"},
                headers={"Retry-After": "1"},
            )

        metrics.orders_submitted_total.labels(result="accepted").inc()
        return OrderResponse.from_order(order)

    @app.get("/orders/{order_id}", response_model=OrderResponse)
    async def get_order(order_id: str, backend: Backend = Depends(get_backend)):
        order = await backend.get(order_id)
        if order is None:
            return JSONResponse(status_code=404, content={"detail": "order not found"})
        return OrderResponse.from_order(order)

    @app.get("/healthz", response_model=HealthResponse)
    async def healthz() -> HealthResponse:
        """Liveness: the process is up. Never touches the backend."""
        return HealthResponse(
            status="ok",
            service=settings.service_name,
            instance=settings.instance_id,
            backend=settings.backend,
        )

    @app.get("/readyz")
    async def readyz(backend: Backend = Depends(get_backend)):
        """Readiness: dependencies answer, so this replica can take traffic."""
        if not await backend.healthy():
            return JSONResponse(
                status_code=503, content={"status": "unavailable", "backend": backend.name}
            )
        depth = await backend.depth()
        metrics.order_queue_depth.set(depth)
        return HealthResponse(
            status="ok",
            service=settings.service_name,
            instance=settings.instance_id,
            backend=backend.name,
            queue_depth=depth,
        )

    @app.get("/metrics")
    async def prometheus_metrics(backend: Backend = Depends(get_backend)) -> Response:
        # Sample saturation at scrape time so the gauge is accurate for the
        # scrape that reads it, even in an API-only replica with no workers.
        try:
            metrics.order_queue_depth.set(await backend.depth())
        except Exception:  # pragma: no cover - transport hiccup
            logger.warning("failed to sample queue depth for scrape", exc_info=True)
        return Response(generate_latest(metrics.REGISTRY), media_type=CONTENT_TYPE_LATEST)

    return app


app = create_app()
