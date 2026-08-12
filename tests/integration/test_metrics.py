"""The dashboard is only as good as the exposition endpoint, so assert on the
actual scrape output rather than on the in-process metric objects."""

from __future__ import annotations

import time

from prometheus_client.parser import text_string_to_metric_families

from tests.conftest import sample_order


def scrape(client) -> list:
    """Return every sample in the exposition, exactly as Prometheus would parse it."""
    response = client.get("/metrics")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    return [
        sample
        for family in text_string_to_metric_families(response.text)
        for sample in family.samples
    ]


def names(samples) -> set[str]:
    return {sample.name for sample in samples}


def value_of(samples, sample_name: str, labels: dict | None = None) -> float:
    """Sum every series named ``sample_name`` whose labels are a superset of ``labels``."""
    return sum(
        sample.value
        for sample in samples
        if sample.name == sample_name
        and (labels is None or labels.items() <= sample.labels.items())
    )


class TestExposition:
    def test_all_expected_series_are_exposed(self, client):
        client.post("/orders", json=sample_order())
        exposed = names(scrape(client))
        for name in (
            "http_requests_total",
            "http_request_duration_seconds_bucket",
            "http_request_duration_seconds_count",
            "http_requests_in_progress",
            "orders_submitted_total",
            "order_processing_duration_seconds_bucket",
            "order_queue_wait_seconds_bucket",
            "order_queue_depth",
            "order_queue_capacity",
            "worker_pool_size",
            "worker_busy",
        ):
            assert name in exposed, f"missing metric {name}"

    def test_service_info_describes_the_instance(self, client):
        info = [s for s in scrape(client) if s.name == "order_service_info"]
        assert len(info) == 1
        assert info[0].labels["instance"] == "test"
        assert info[0].labels["backend"] == "memory"


class TestRequestMetrics:
    def test_request_counter_increments_per_call(self, client):
        before = value_of(scrape(client), "http_requests_total", {"path": "/orders"})
        for _ in range(5):
            client.post("/orders", json=sample_order())
        after = value_of(scrape(client), "http_requests_total", {"path": "/orders"})
        assert after - before == 5

    def test_paths_are_labelled_by_route_template(self, client):
        order_id = client.post("/orders", json=sample_order()).json()["order_id"]
        client.get(f"/orders/{order_id}")
        paths = {
            sample.labels["path"]
            for sample in scrape(client)
            if sample.name == "http_requests_total"
        }
        # The concrete id must never appear, or cardinality explodes.
        assert "/orders/{order_id}" in paths
        assert not any(order_id in path for path in paths)

    def test_status_codes_are_labelled(self, client):
        client.get("/orders/nope")
        assert value_of(scrape(client), "http_requests_total", {"status": "404"}) >= 1

    def test_unmatched_routes_share_one_series(self, client):
        client.get("/no/such/route/a")
        client.get("/no/such/route/b")
        assert value_of(scrape(client), "http_requests_total", {"path": "unmatched"}) >= 2

    def test_latency_histogram_records_observations(self, client):
        client.post("/orders", json=sample_order())
        families = scrape(client)
        count = value_of(families, "http_request_duration_seconds_count", {"path": "/orders"})
        total = value_of(families, "http_request_duration_seconds_sum", {"path": "/orders"})
        assert count >= 1
        assert total > 0

    def test_inflight_gauge_only_counts_the_live_request(self, client):
        client.post("/orders", json=sample_order())
        # The scrape itself is in flight while it renders, so 1 is the floor;
        # anything higher means a finished request leaked the gauge.
        assert value_of(scrape(client), "http_requests_in_progress") == 1


class TestPipelineMetrics:
    def test_submitted_and_processed_counters_track_orders(self, client):
        before = value_of(scrape(client), "orders_processed_total", {"result": "completed"})
        ids = [client.post("/orders", json=sample_order()).json()["order_id"] for _ in range(10)]

        deadline = time.perf_counter() + 5
        while time.perf_counter() < deadline:
            if all(client.get(f"/orders/{i}").json()["status"] == "completed" for i in ids):
                break
            time.sleep(0.02)

        families = scrape(client)
        assert value_of(families, "orders_submitted_total", {"result": "accepted"}) >= 10
        assert value_of(families, "orders_processed_total", {"result": "completed"}) - before == 10
        assert value_of(families, "order_processing_duration_seconds_count") >= 10
        assert value_of(families, "order_queue_wait_seconds_count") >= 10

    def test_retries_and_failures_are_counted(self, settings):
        from fastapi.testclient import TestClient

        from app.main import create_app

        flaky = settings.model_copy(update={"failure_rate": 1.0, "max_attempts": 2})
        with TestClient(create_app(flaky)) as client:
            order_id = client.post("/orders", json=sample_order()).json()["order_id"]
            deadline = time.perf_counter() + 5
            while time.perf_counter() < deadline:
                if client.get(f"/orders/{order_id}").json()["status"] == "failed":
                    break
                time.sleep(0.02)
            families = scrape(client)
            assert value_of(families, "orders_processed_total", {"result": "retried"}) >= 1
            assert value_of(families, "orders_processed_total", {"result": "failed"}) >= 1

    def test_saturation_gauges_reflect_the_backlog(self, api_only_client):
        for _ in range(7):
            api_only_client.post("/orders", json=sample_order())
        families = scrape(api_only_client)
        assert value_of(families, "order_queue_depth") == 7
        assert value_of(families, "order_queue_capacity") == 100

    def test_worker_pool_size_is_reported(self, client):
        assert value_of(scrape(client), "worker_pool_size") == 2

    def test_rejected_orders_are_counted(self, settings):
        from fastapi.testclient import TestClient

        from app.main import create_app

        tiny = settings.model_copy(update={"queue_max_size": 1, "run_workers": False})
        with TestClient(create_app(tiny)) as client:
            client.post("/orders", json=sample_order())
            client.post("/orders", json=sample_order())
            assert value_of(scrape(client), "orders_submitted_total", {"result": "rejected"}) >= 1
