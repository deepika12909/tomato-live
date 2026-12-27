"""Mock payment provider webhook.

Signature:  X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
Rejected:   bad/missing signature (401), timestamp older/newer than tolerance (401, anti-replay)
Idempotent: event `id` is a primary key; a second delivery returns 200 {"duplicate": true}
            and changes nothing.
"""
import hashlib
import hmac
import json
import time

from fastapi import APIRouter, Depends, Request
from fastapi.concurrency import run_in_threadpool

from . import config as cfg
from .auth import Principal, require
from .db import add_event, conn, tx
from .errors import AppError
from .orders import change_status

router = APIRouter(prefix="/api/payments", tags=["payments"])


def sign(raw: bytes, ts: int | None = None, secret: str | None = None) -> str:
    ts = ts or int(time.time())
    mac = hmac.new((secret or cfg.WEBHOOK_SECRET).encode(), f"{ts}.".encode() + raw, hashlib.sha256).hexdigest()
    return f"t={ts},v1={mac}"


def verify(header: str | None, raw: bytes) -> None:
    if not header:
        raise AppError(401, "INVALID_SIGNATURE", "Missing X-Signature header")
    try:
        parts = dict(p.split("=", 1) for p in header.split(","))
        ts, v1 = int(parts["t"]), parts["v1"]
    except Exception:
        raise AppError(401, "INVALID_SIGNATURE", "Malformed X-Signature header")
    expected = hmac.new(cfg.WEBHOOK_SECRET.encode(), f"{ts}.".encode() + raw, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, v1):
        raise AppError(401, "INVALID_SIGNATURE", "Signature mismatch")
    if abs(time.time() - ts) > cfg.WEBHOOK_TOLERANCE_SECONDS:
        raise AppError(401, "STALE_SIGNATURE", "Signature timestamp outside tolerance (possible replay)")


def process_event(raw: bytes) -> dict:
    try:
        ev = json.loads(raw)
        eid, etype, data = str(ev["id"]), ev["type"], ev.get("data") or {}
    except Exception:
        raise AppError(400, "BAD_EVENT", "Body must be JSON with id, type, data")
    order_id = data.get("order_id")
    accept_after = False
    with tx() as c:
        if c.execute("SELECT 1 FROM payment_events WHERE id=?", (eid,)).fetchone():
            return {"received": True, "duplicate": True}
        if etype not in ("payment.succeeded", "payment.failed"):
            c.execute("INSERT INTO payment_events(id, order_id, type, received_at) VALUES (?,?,?,?)", (eid, order_id, etype, time.time()))
            return {"received": True, "ignored": True}
        o = c.execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone() if order_id else None
        if not o:
            raise AppError(404, "ORDER_NOT_FOUND", "Unknown order_id in event")
        if etype == "payment.succeeded":
            try:
                amount = float(data["amount"])
            except Exception:
                raise AppError(422, "VALIDATION_ERROR", "data.amount is required")
            if abs(amount - o["total"]) > 0.009:
                raise AppError(422, "AMOUNT_MISMATCH", f"Amount {amount} does not match order total {o['total']}")
        c.execute("INSERT INTO payment_events(id, order_id, type, received_at) VALUES (?,?,?,?)", (eid, order_id, etype, time.time()))
        now = time.time()
        if etype == "payment.failed":
            if o["payment_status"] == "PENDING":
                c.execute("UPDATE orders SET payment_status='FAILED', updated_at=? WHERE id=?", (now, order_id))
            add_event(c, order_id, "payment_failed")
            return {"received": True, "order_id": order_id, "payment_status": "FAILED"}
        if o["status"] == "CANCELLED":
            c.execute("UPDATE orders SET payment_status='REFUNDED', updated_at=? WHERE id=?", (now, order_id))
            add_event(c, order_id, "payment_refunded", {"reason": "order cancelled before payment settled"})
            return {"received": True, "order_id": order_id, "payment_status": "REFUNDED"}
        c.execute("UPDATE orders SET payment_status='PAID', updated_at=? WHERE id=?", (now, order_id))
        add_event(c, order_id, "payment_succeeded", {"event_id": eid, "amount": amount})
        accept_after = o["status"] == "PLACED"
    if accept_after:     # payment confirmed -> order is accepted into the pipeline
        change_status(order_id, "ACCEPTED", None, system=True)
    return {"received": True, "order_id": order_id, "payment_status": "PAID"}


@router.post("/webhook", summary="Signed payment webhook (mock provider)")
async def webhook(request: Request):
    raw = await request.body()
    verify(request.headers.get("x-signature"), raw)
    return await run_in_threadpool(process_event, raw)


@router.post("/mock/charge/{order_id}", summary="Mock provider: charge the order and deliver a signed webhook")
def mock_charge(order_id: str, p: Principal = Depends(require("customer", "admin"))):
    o = conn().execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
    if not o or (p.role == "customer" and o["customer_id"] != p.id):
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    raw = json.dumps({"id": f"evt_{order_id}_{int(time.time() * 1000)}", "type": "payment.succeeded",
                      "data": {"order_id": order_id, "amount": o["total"]}}).encode()
    verify(sign(raw), raw)          # the same path real deliveries take
    return process_event(raw)
