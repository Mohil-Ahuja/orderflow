"""Locust scenario, for interactive/distributed runs.

The bundled harness (``python -m loadtest.harness``) is the reproducible,
CI-friendly path. Use Locust when you want the live web UI or want to drive
load from several machines:

    locust -f loadtest/locustfile.py --host http://localhost:8000
    locust -f loadtest/locustfile.py --host http://localhost:8000 \
        --headless -u 200 -r 50 -t 2m
"""

from __future__ import annotations

import random

from locust import HttpUser, between, task

SKUS = [f"SKU-{n:04d}" for n in range(500)]


class OrderUser(HttpUser):
    wait_time = between(0.0, 0.05)

    @task(10)
    def submit_order(self) -> None:
        payload = {
            "customer_id": f"cust-{random.randrange(10_000):05d}",
            "items": [
                {
                    "sku": random.choice(SKUS),
                    "quantity": random.randrange(1, 5),
                    "unit_price_cents": random.randrange(500, 20_000),
                }
                for _ in range(random.randrange(1, 4))
            ],
        }
        with self.client.post("/orders", json=payload, catch_response=True) as response:
            if response.status_code == 202:
                response.success()
                self.last_order_id = response.json()["order_id"]
            elif response.status_code == 503:
                # Deliberate load shedding: record it, but do not call it a bug.
                response.failure("queue full (load shed)")
            else:
                response.failure(f"unexpected status {response.status_code}")

    @task(1)
    def poll_order(self) -> None:
        order_id = getattr(self, "last_order_id", None)
        if not order_id:
            return
        self.client.get(f"/orders/{order_id}", name="/orders/{order_id}")

    @task(1)
    def health(self) -> None:
        self.client.get("/readyz")
