from __future__ import annotations

import time

from tests.conftest import sample_order


def wait_for_status(client, order_id: str, statuses=("completed", "failed"), timeout: float = 5.0):
    deadline = time.perf_counter() + timeout
    last = None
    while time.perf_counter() < deadline:
        last = client.get(f"/orders/{order_id}").json()
        if last["status"] in statuses:
            return last
        time.sleep(0.02)
    raise AssertionError(f"order stuck in {last['status'] if last else 'unknown'}")


class TestSubmitOrder:
    def test_accepts_a_valid_order(self, client):
        response = client.post("/orders", json=sample_order())
        assert response.status_code == 202
        body = response.json()
        assert body["status"] in ("pending", "processing", "completed")
        assert body["total_cents"] == 1000
        assert body["customer_id"] == "cust-001"

    def test_rejects_a_malformed_order(self, client):
        assert client.post("/orders", json={"customer_id": "c"}).status_code == 422
        assert client.post("/orders", json={"customer_id": "c", "items": []}).status_code == 422

    def test_rejects_unknown_fields(self, client):
        payload = sample_order()
        payload["admin"] = True
        assert client.post("/orders", json=payload).status_code == 422

    def test_every_order_gets_a_distinct_id(self, client):
        ids = {client.post("/orders", json=sample_order()).json()["order_id"] for _ in range(25)}
        assert len(ids) == 25

    def test_response_carries_a_request_id(self, client):
        response = client.post("/orders", json=sample_order())
        assert response.headers["X-Request-ID"]

    def test_supplied_request_id_is_echoed_back(self, client):
        response = client.post("/orders", json=sample_order(), headers={"X-Request-ID": "trace-me"})
        assert response.headers["X-Request-ID"] == "trace-me"


class TestIdempotency:
    def test_replaying_a_key_returns_the_original_order(self, client):
        payload = sample_order(idempotency_key="key-123")
        first = client.post("/orders", json=payload)
        second = client.post("/orders", json=payload)
        assert first.status_code == 202
        assert second.status_code == 200
        assert second.json()["order_id"] == first.json()["order_id"]

    def test_different_keys_create_different_orders(self, client):
        a = client.post("/orders", json=sample_order(idempotency_key="key-a"))
        b = client.post("/orders", json=sample_order(idempotency_key="key-b"))
        assert a.json()["order_id"] != b.json()["order_id"]


class TestGetOrder:
    def test_unknown_order_is_404(self, client):
        response = client.get("/orders/does-not-exist")
        assert response.status_code == 404
        assert response.json()["detail"] == "order not found"

    def test_order_reaches_completed(self, client):
        order_id = client.post("/orders", json=sample_order()).json()["order_id"]
        settled = wait_for_status(client, order_id)
        assert settled["status"] == "completed"
        assert settled["attempts"] == 1

    def test_orders_stay_pending_without_workers(self, api_only_client):
        order_id = api_only_client.post("/orders", json=sample_order()).json()["order_id"]
        time.sleep(0.1)
        assert api_only_client.get(f"/orders/{order_id}").json()["status"] == "pending"


class TestLoadShedding:
    def test_full_queue_returns_503_with_retry_after(self, settings):
        from fastapi.testclient import TestClient

        from app.main import create_app

        tiny = settings.model_copy(update={"queue_max_size": 3, "run_workers": False})
        with TestClient(create_app(tiny)) as client:
            for _ in range(3):
                assert client.post("/orders", json=sample_order()).status_code == 202
            shed = client.post("/orders", json=sample_order())
            assert shed.status_code == 503
            assert shed.headers["Retry-After"] == "1"
            assert "queue" in shed.json()["detail"]


class TestHealth:
    def test_healthz_reports_liveness(self, client):
        body = client.get("/healthz").json()
        assert body["status"] == "ok"
        assert body["instance"] == "test"
        assert body["backend"] == "memory"

    def test_readyz_reports_queue_depth(self, api_only_client):
        for _ in range(4):
            api_only_client.post("/orders", json=sample_order())
        body = api_only_client.get("/readyz").json()
        assert body["status"] == "ok"
        assert body["queue_depth"] == 4

    def test_readyz_is_503_when_the_backend_is_down(self, client):
        class DeadBackend:
            name = "memory"

            async def healthy(self):
                return False

        original = client.app.state.backend
        client.app.state.backend = DeadBackend()
        try:
            response = client.get("/readyz")
            assert response.status_code == 503
            assert response.json()["status"] == "unavailable"
        finally:
            client.app.state.backend = original
