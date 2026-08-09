"""Prometheus instrumentation.

The metric set is chosen to cover the four golden signals:
  latency      -> http_request_duration_seconds, order_processing_duration_seconds
  traffic      -> http_requests_total, orders_submitted_total
  errors       -> http_requests_total{status=...}, orders_processed_total{result="failed"}
  saturation   -> order_queue_depth, order_queue_capacity, http_requests_in_progress,
                  worker_busy / worker_pool_size, order_queue_wait_seconds
"""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, Info

REGISTRY = CollectorRegistry(auto_describe=True)

# Buckets tuned for a sub-second API: fine detail below 250ms, long tail to 10s.
_LATENCY_BUCKETS = (
    0.001,
    0.005,
    0.01,
    0.025,
    0.05,
    0.075,
    0.1,
    0.25,
    0.5,
    0.75,
    1.0,
    2.5,
    5.0,
    10.0,
)

service_info = Info(
    "order_service", "Static information about this service instance", registry=REGISTRY
)

http_requests_total = Counter(
    "http_requests_total",
    "HTTP requests by method, route template and status code",
    ["method", "path", "status"],
    registry=REGISTRY,
)

http_request_duration_seconds = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency in seconds",
    ["method", "path"],
    buckets=_LATENCY_BUCKETS,
    registry=REGISTRY,
)

http_requests_in_progress = Gauge(
    "http_requests_in_progress",
    "HTTP requests currently being served",
    registry=REGISTRY,
)

orders_submitted_total = Counter(
    "orders_submitted_total",
    "Orders accepted by the API",
    ["result"],  # accepted | duplicate | rejected
    registry=REGISTRY,
)

orders_processed_total = Counter(
    "orders_processed_total",
    "Orders that finished processing in a worker",
    ["result"],  # completed | failed | retried
    registry=REGISTRY,
)

order_processing_duration_seconds = Histogram(
    "order_processing_duration_seconds",
    "Time a worker spent processing one order",
    buckets=_LATENCY_BUCKETS,
    registry=REGISTRY,
)

order_queue_wait_seconds = Histogram(
    "order_queue_wait_seconds",
    "Time an order waited in the queue before a worker picked it up",
    buckets=_LATENCY_BUCKETS,
    registry=REGISTRY,
)

order_queue_depth = Gauge(
    "order_queue_depth",
    "Orders currently waiting in the queue",
    registry=REGISTRY,
)

order_queue_capacity = Gauge(
    "order_queue_capacity",
    "Maximum queue size before the API sheds load",
    registry=REGISTRY,
)

worker_pool_size = Gauge("worker_pool_size", "Worker coroutines in this process", registry=REGISTRY)

worker_busy = Gauge(
    "worker_busy", "Worker coroutines currently processing an order", registry=REGISTRY
)
