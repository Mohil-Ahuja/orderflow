from __future__ import annotations

import pytest
from pydantic import ValidationError

from app.models import Order, OrderItem, OrderRequest, OrderResponse, OrderStatus


def test_item_subtotal_multiplies_quantity_by_price():
    item = OrderItem(sku="SKU-1", quantity=3, unit_price_cents=250)
    assert item.subtotal_cents == 750


def test_request_total_sums_all_items():
    request = OrderRequest(
        customer_id="cust-1",
        items=[
            OrderItem(sku="A", quantity=2, unit_price_cents=100),
            OrderItem(sku="B", quantity=1, unit_price_cents=350),
        ],
    )
    assert request.total_cents == 550


@pytest.mark.parametrize(
    "payload",
    [
        {"customer_id": "", "items": [{"sku": "A", "quantity": 1, "unit_price_cents": 1}]},
        {"customer_id": "c", "items": []},
        {"customer_id": "c", "items": [{"sku": "A", "quantity": 0, "unit_price_cents": 1}]},
        {"customer_id": "c", "items": [{"sku": "A", "quantity": 1, "unit_price_cents": -1}]},
        {"customer_id": "c", "items": [{"sku": "A", "quantity": 1}]},
    ],
)
def test_invalid_requests_are_rejected(payload):
    with pytest.raises(ValidationError):
        OrderRequest(**payload)


def test_unknown_fields_are_rejected():
    with pytest.raises(ValidationError):
        OrderRequest(
            customer_id="c",
            items=[{"sku": "A", "quantity": 1, "unit_price_cents": 1}],
            surprise="value",
        )


def test_order_from_request_starts_pending_with_computed_total():
    request = OrderRequest(
        customer_id="cust-9", items=[OrderItem(sku="A", quantity=4, unit_price_cents=125)]
    )
    order = Order.from_request(request)
    assert order.status is OrderStatus.PENDING
    assert order.total_cents == 500
    assert order.attempts == 0
    assert len(order.order_id) == 32


def test_order_ids_are_unique():
    request = OrderRequest(
        customer_id="c", items=[OrderItem(sku="A", quantity=1, unit_price_cents=1)]
    )
    ids = {Order.from_request(request).order_id for _ in range(200)}
    assert len(ids) == 200


def test_touch_updates_status_error_and_timestamp():
    order = Order(customer_id="c", items=[], total_cents=10)
    before = order.updated_at
    order.touch(OrderStatus.FAILED, error="boom")
    assert order.status is OrderStatus.FAILED
    assert order.error == "boom"
    assert order.updated_at >= before


def test_response_omits_line_items():
    order = Order(
        customer_id="c",
        items=[OrderItem(sku="A", quantity=1, unit_price_cents=10)],
        total_cents=10,
    )
    response = OrderResponse.from_order(order)
    assert not hasattr(response, "items")
    assert response.order_id == order.order_id
