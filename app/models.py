"""Domain models and API schemas."""

from __future__ import annotations

import time
import uuid
from enum import StrEnum
from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field


class OrderStatus(StrEnum):
    """Lifecycle of an order. A StrEnum so the value serialises as a plain
    string in JSON and in metric labels."""

    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"


class OrderItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    sku: Annotated[str, Field(min_length=1, max_length=64)]
    quantity: Annotated[int, Field(ge=1, le=1000)]
    unit_price_cents: Annotated[int, Field(ge=0, le=100_000_00)]

    @property
    def subtotal_cents(self) -> int:
        return self.quantity * self.unit_price_cents


class OrderRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    customer_id: Annotated[str, Field(min_length=1, max_length=64)]
    items: Annotated[list[OrderItem], Field(min_length=1, max_length=100)]
    # Optional client-supplied key: replaying the same key returns the original
    # order instead of creating a duplicate.
    idempotency_key: Annotated[str | None, Field(default=None, max_length=128)] = None

    @property
    def total_cents(self) -> int:
        return sum(item.subtotal_cents for item in self.items)


class Order(BaseModel):
    """An accepted order as it moves through the pipeline."""

    model_config = ConfigDict(extra="forbid")

    order_id: str = Field(default_factory=lambda: uuid.uuid4().hex)
    customer_id: str
    items: list[OrderItem]
    total_cents: int
    status: OrderStatus = OrderStatus.PENDING
    attempts: int = 0
    error: str | None = None
    created_at: float = Field(default_factory=time.time)
    updated_at: float = Field(default_factory=time.time)

    @classmethod
    def from_request(cls, request: OrderRequest) -> Order:
        return cls(
            customer_id=request.customer_id,
            items=list(request.items),
            total_cents=request.total_cents,
        )

    def touch(self, status: OrderStatus, error: str | None = None) -> None:
        self.status = status
        self.error = error
        self.updated_at = time.time()


class OrderResponse(BaseModel):
    order_id: str
    customer_id: str
    status: OrderStatus
    total_cents: int
    attempts: int
    error: str | None = None
    created_at: float
    updated_at: float

    @classmethod
    def from_order(cls, order: Order) -> OrderResponse:
        return cls(**order.model_dump(exclude={"items"}))


class HealthResponse(BaseModel):
    status: str
    service: str
    instance: str
    backend: str
    queue_depth: int | None = None
