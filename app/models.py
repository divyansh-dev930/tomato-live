import uuid
from datetime import datetime, timezone

from sqlalchemy import JSON, DateTime, Float, ForeignKey, Integer, String
from sqlalchemy.orm import Mapped, mapped_column

from app.database import Base


def utcnow():
    return datetime.now(timezone.utc)


def new_id():
    return str(uuid.uuid4())


class Actor(Base):
    __tablename__ = "actors"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=new_id)
    role: Mapped[str] = mapped_column(String(32), index=True)
    name: Mapped[str] = mapped_column(String(120))
    lat: Mapped[float] = mapped_column(Float, default=0.0)
    lng: Mapped[float] = mapped_column(Float, default=0.0)
    capacity: Mapped[int] = mapped_column(Integer, default=2)
    active_orders: Mapped[int] = mapped_column(Integer, default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )


class Order(Base):
    __tablename__ = "orders"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=new_id)
    customer_id: Mapped[str] = mapped_column(
        String, ForeignKey("actors.id"), index=True
    )
    restaurant_id: Mapped[str] = mapped_column(
        String, ForeignKey("actors.id"), index=True
    )
    rider_id: Mapped[str | None] = mapped_column(
        String, ForeignKey("actors.id"), nullable=True, index=True
    )
    status: Mapped[str] = mapped_column(String(32), default="PLACED", index=True)
    payment_status: Mapped[str] = mapped_column(String(32), default="PENDING")
    total: Mapped[float] = mapped_column(Float, default=0.0)
    items: Mapped[list] = mapped_column(JSON, default=list)
    pickup_lat: Mapped[float] = mapped_column(Float, default=0.0)
    pickup_lng: Mapped[float] = mapped_column(Float, default=0.0)
    drop_lat: Mapped[float] = mapped_column(Float, default=0.0)
    drop_lng: Mapped[float] = mapped_column(Float, default=0.0)
    surge_multiplier: Mapped[float] = mapped_column(Float, default=1.0)
    batch_id: Mapped[str | None] = mapped_column(String, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow
    )


class DispatchOffer(Base):
    __tablename__ = "dispatch_offers"
    id: Mapped[str] = mapped_column(String, primary_key=True, default=new_id)
    order_id: Mapped[str] = mapped_column(String, ForeignKey("orders.id"), index=True)
    rider_id: Mapped[str] = mapped_column(String, ForeignKey("actors.id"), index=True)
    status: Mapped[str] = mapped_column(String(32), default="PENDING", index=True)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )


class IdempotencyKey(Base):
    __tablename__ = "idempotency_keys"
    key: Mapped[str] = mapped_column(String(255), primary_key=True)
    actor_id: Mapped[str] = mapped_column(String, index=True)
    response_status: Mapped[int] = mapped_column(Integer)
    response_body: Mapped[dict] = mapped_column(JSON)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )


class WebhookEvent(Base):
    __tablename__ = "webhook_events"
    event_id: Mapped[str] = mapped_column(String(255), primary_key=True)
    event_type: Mapped[str] = mapped_column(String(64))
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )


class DispatchJob(Base):
    __tablename__ = "dispatch_jobs"
    order_id: Mapped[str] = mapped_column(
        ForeignKey("orders.id", ondelete="CASCADE"), primary_key=True
    )
    due: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), index=True, default=utcnow
    )


class Receipt(Base):
    __tablename__ = "order_receipts"
    actor: Mapped[str] = mapped_column(primary_key=True)
    key: Mapped[str] = mapped_column(primary_key=True)
    fingerprint: Mapped[str]
    response: Mapped[dict] = mapped_column(JSON)
