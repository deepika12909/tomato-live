"""Orders: creation (idempotent), state machine, reads, SSE tracking."""
import asyncio
import hashlib
import json
import sqlite3
import time
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Header, Query, Request, Response
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import StreamingResponse
from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator

from .auth import Principal, get_principal, require
from .db import add_event, conn, new_id, tx
from .dispatch import dispatcher, enqueue
from .errors import AppError
from .live import assignments, eta_seconds, hub, rider_point

router = APIRouter(prefix="/api", tags=["orders"])

LEGAL = {
    "PLACED": ["ACCEPTED", "CANCELLED"],
    "ACCEPTED": ["READY", "CANCELLED"],
    "READY": ["PICKED_UP", "CANCELLED"],
    "PICKED_UP": ["DELIVERED"],
    "DELIVERED": [],
    "CANCELLED": [],
}
STATUSES = list(LEGAL)
# who may cancel from which state
CANCEL_FROM = {"customer": ("PLACED", "ACCEPTED"), "restaurant": ("PLACED", "ACCEPTED", "READY"),
               "admin": ("PLACED", "ACCEPTED", "READY")}


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat().replace("+00:00", "Z") if ts else None


# ---------------------------------------------------------------- schemas
class LatLng(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180, validation_alias=AliasChoices("lng", "lon", "longitude"))


class Item(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="ignore")
    name: str = Field("item", max_length=120, validation_alias=AliasChoices("name", "item_id", "id", "sku"))
    qty: int = Field(1, ge=1, le=50, validation_alias=AliasChoices("qty", "quantity"))
    price: float | None = Field(None, ge=0, le=100000, validation_alias=AliasChoices("price", "unit_price"))


class OrderIn(BaseModel):
    model_config = ConfigDict(populate_by_name=True, extra="ignore")
    restaurant_id: str = Field(min_length=1)
    items: list[Item] = Field(min_length=1, max_length=50)
    delivery: LatLng | None = Field(None, validation_alias=AliasChoices(
        "delivery", "delivery_location", "dropoff", "customer_location", "location"))
    notes: str | None = Field(None, max_length=500)


class StatusIn(BaseModel):
    status: str
    reason: str | None = Field(None, max_length=300)

    @field_validator("status", mode="before")
    @classmethod
    def _norm(cls, v):
        v = str(v).upper()
        if v not in STATUSES:
            raise ValueError(f"must be one of {STATUSES}")
        return v


# ---------------------------------------------------------------- views
DEFAULT_PRICE = 10.0   # no menu service in this build: missing price defaults to 10.00


def order_json(o: sqlite3.Row, timeline: bool = False) -> dict:
    pickup, drop = (o["pickup_lat"], o["pickup_lng"]), (o["drop_lat"], o["drop_lng"])
    rp = rider_point(o["rider_id"]) if o["status"] in ("READY", "PICKED_UP") else None
    d = {
        "id": o["id"], "status": o["status"], "total": o["total"], "currency": "INR",
        "payment_status": o["payment_status"], "customer_id": o["customer_id"],
        "restaurant_id": o["restaurant_id"], "rider_id": o["rider_id"],
        "items": json.loads(o["items"]),
        "pickup": {"lat": o["pickup_lat"], "lng": o["pickup_lng"]},
        "delivery": {"lat": o["drop_lat"], "lng": o["drop_lng"]},
        "rider_location": {"lat": rp[0], "lng": rp[1]} if rp else None,
        "eta_seconds": eta_seconds(o["status"], rp, pickup, drop),
        "created_at": iso(o["created_at"]), "updated_at": iso(o["updated_at"]),
    }
    if o["status"] == "CANCELLED":
        d["cancelled_by"], d["cancel_reason"] = o["cancelled_by"], o["cancel_reason"]
    if timeline:
        d["timeline"] = [{"type": e["type"], "at": iso(e["ts"]), "data": json.loads(e["data"]) if e["data"] else None}
                         for e in conn().execute("SELECT * FROM order_events WHERE order_id=? ORDER BY id", (o["id"],))]
    return d


def can_view(o: sqlite3.Row, p: Principal) -> bool:
    return (p.role == "admin" or (p.role == "customer" and o["customer_id"] == p.id)
            or (p.role == "restaurant" and o["restaurant_id"] == p.id)
            or (p.role == "rider" and o["rider_id"] == p.id))


def load_visible(order_id: str, p: Principal) -> sqlite3.Row:
    o = conn().execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
    if not o:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    if not can_view(o, p):
        raise AppError(403, "FORBIDDEN", "You cannot access this order")
    return o


# ---------------------------------------------------------------- create
@router.post("/orders", status_code=201, summary="Place an order (idempotent via Idempotency-Key)")
def create_order(body: OrderIn, response: Response, p: Principal = Depends(require("customer")),
                 idempotency_key: str | None = Header(None, max_length=200)):
    c = conn()
    rest = c.execute("SELECT * FROM users WHERE id=? AND role='restaurant'", (body.restaurant_id,)).fetchone()
    if not rest:
        raise AppError(404, "RESTAURANT_NOT_FOUND", "Restaurant not found")
    if rest["lat"] is None:
        raise AppError(422, "RESTAURANT_NO_LOCATION", "Restaurant has no location")
    drop = body.delivery
    if drop is None:
        cus = c.execute("SELECT lat, lng FROM users WHERE id=?", (p.id,)).fetchone()
        if not cus or cus["lat"] is None:
            raise AppError(422, "VALIDATION_ERROR", "delivery location is required",
                           [{"field": "delivery", "message": "required when the customer has no saved location"}])
        drop = LatLng(lat=cus["lat"], lng=cus["lng"])
    items = [{"name": i.name, "qty": i.qty, "price": i.price if i.price is not None else DEFAULT_PRICE}
             for i in body.items]
    total = round(sum(i["qty"] * i["price"] for i in items), 2)
    req_hash = hashlib.sha256(json.dumps(
        {"r": body.restaurant_id, "i": items, "d": [drop.lat, drop.lng]}, sort_keys=True).encode()).hexdigest()

    def existing():
        row = c.execute("SELECT * FROM orders WHERE customer_id=? AND idem_key=?", (p.id, idempotency_key)).fetchone()
        if row and row["idem_hash"] != req_hash:
            raise AppError(409, "IDEMPOTENCY_KEY_REUSED", "Idempotency-Key was used with a different request body")
        return row

    if idempotency_key:
        row = existing()
        if row:
            response.headers["Idempotent-Replay"] = "true"
            return order_json(row)
    oid, now = new_id("ord"), time.time()
    try:
        with tx() as c:
            c.execute(
                "INSERT INTO orders(id, customer_id, restaurant_id, status, payment_status, total, items, pickup_lat, pickup_lng,"
                " drop_lat, drop_lng, idem_key, idem_hash, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (oid, p.id, body.restaurant_id, "PLACED", "PENDING", total, json.dumps(items), rest["lat"], rest["lng"],
                 drop.lat, drop.lng, idempotency_key, req_hash, now, now))
            add_event(c, oid, "created", {"total": total})
    except sqlite3.IntegrityError:               # lost the race to a parallel request with the same key
        row = existing()
        if not row:
            raise
        response.headers["Idempotent-Replay"] = "true"
        return order_json(row)
    return order_json(conn().execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone())


# ---------------------------------------------------------------- status machine
def change_status(order_id: str, new: str, p: Principal, reason: str | None = None, system: bool = False) -> dict:
    with tx() as c:
        o = c.execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
        if not o:
            raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
        cur = o["status"]
        if not system:
            if not can_view(o, p):
                raise AppError(403, "FORBIDDEN", "You cannot modify this order")
            allowed_roles = {"ACCEPTED": ("restaurant", "admin"), "READY": ("restaurant", "admin"),
                             "PICKED_UP": ("rider", "admin"), "DELIVERED": ("rider", "admin"),
                             "CANCELLED": ("customer", "restaurant", "admin"), "PLACED": ()}[new]
            if p.role not in allowed_roles:
                raise AppError(403, "FORBIDDEN", f"Role {p.role} cannot set {new}")
        if new == "ACCEPTED" and cur == "ACCEPTED":
            return order_json(o)                                       # auto-accepted on payment: no-op
        if new not in LEGAL[cur]:
            raise AppError(409, "ILLEGAL_TRANSITION", f"Cannot go from {cur} to {new}",
                           {"from": cur, "to": new, "allowed": LEGAL[cur]})
        if new == "ACCEPTED" and o["payment_status"] != "PAID":
            raise AppError(402, "PAYMENT_REQUIRED", "Order can only be accepted after payment succeeded")
        if new == "CANCELLED" and not system and cur not in CANCEL_FROM[p.role]:
            raise AppError(409, "CANCELLATION_NOT_ALLOWED", f"{p.role} cannot cancel an order that is {cur}")
        if new in ("PICKED_UP", "DELIVERED") and not o["rider_id"]:
            raise AppError(409, "NO_RIDER_ASSIGNED", "No rider is assigned to this order")
        now = time.time()
        pay = o["payment_status"]
        c.execute("UPDATE orders SET status=?, updated_at=? WHERE id=?", (new, now, order_id))
        data = {"by": "system" if system else p.id, "role": "system" if system else p.role}
        if new == "READY":
            enqueue(c, order_id)
        if new == "CANCELLED":
            c.execute("UPDATE orders SET cancelled_by=?, cancel_reason=?, payment_status=? WHERE id=?",
                      (data["role"], reason, "REFUNDED" if pay == "PAID" else pay, order_id))
            c.execute("UPDATE offers SET status='CANCELLED', responded_at=? WHERE order_id=? AND status IN ('PENDING','ACCEPTED')",
                      (now, order_id))
            c.execute("DELETE FROM jobs WHERE order_id=?", (order_id,))
            data["reason"] = reason
        add_event(c, order_id, new.lower(), data)
        o2 = c.execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
    # side effects after commit
    if new == "PICKED_UP":
        assignments.set_status(order_id, new)
    if new in ("DELIVERED", "CANCELLED"):
        assignments.release(order_id)
    out = order_json(o2)
    hub.publish(order_id, "status", {"order_id": order_id, "status": new, "eta_seconds": out["eta_seconds"],
                                     "rider_id": o2["rider_id"], "rider_location": out["rider_location"]})
    if new in ("READY", "CANCELLED"):
        dispatcher.wake()
    return out


@router.post("/orders/{order_id}/status", summary="Move an order through its state machine")
def post_status(order_id: str, body: StatusIn, p: Principal = Depends(get_principal)):
    return change_status(order_id, body.status, p, body.reason)


# ---------------------------------------------------------------- reads
@router.get("/orders/{order_id}", summary="Order with live ETA and timeline")
def get_order(order_id: str, p: Principal = Depends(get_principal)):
    return order_json(load_visible(order_id, p), timeline=True)


@router.get("/orders", summary="List my orders (admin: all)")
def list_orders(p: Principal = Depends(get_principal), limit: int = Query(50, ge=1, le=200), status: str | None = None):
    col = {"customer": "customer_id", "restaurant": "restaurant_id", "rider": "rider_id"}.get(p.role)
    q, args = "SELECT * FROM orders WHERE 1=1", []
    if col:
        q += f" AND {col}=?"
        args.append(p.id)
    if status:
        q += " AND status=?"
        args.append(status.upper())
    rows = conn().execute(q + " ORDER BY created_at DESC LIMIT ?", (*args, limit)).fetchall()
    return {"orders": [order_json(r) for r in rows]}


# ---------------------------------------------------------------- SSE tracking
def _sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"


def snapshot(order_id: str) -> dict:
    o = conn().execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
    j = order_json(o)
    return {"order_id": order_id, "status": j["status"], "rider_id": j["rider_id"],
            "rider_location": j["rider_location"], "eta_seconds": j["eta_seconds"]}


@router.get("/orders/{order_id}/track", summary="Server-Sent Events: status, rider location and ETA",
            description="Events: `snapshot` (first), `status`, `location`. Auth via Bearer header or `?token=`. "
                        "Stream ends after DELIVERED/CANCELLED. Keep-alive comment every 15 s.")
async def track(order_id: str, request: Request, p: Principal = Depends(get_principal)):
    await run_in_threadpool(load_visible, order_id, p)
    q = hub.subscribe(order_id)               # subscribe first so nothing is missed between snapshot and stream

    async def gen():
        try:
            snap = await run_in_threadpool(snapshot, order_id)
            yield _sse("snapshot", snap)
            if snap["status"] in ("DELIVERED", "CANCELLED"):
                return
            while True:
                if await request.is_disconnected():
                    break
                try:
                    ev, data = await asyncio.wait_for(q.get(), timeout=15)
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
                    continue
                yield _sse(ev, data)
                if ev == "status" and data.get("status") in ("DELIVERED", "CANCELLED"):
                    break
        finally:
            hub.unsubscribe(order_id, q)

    return StreamingResponse(gen(), media_type="text/event-stream",
                             headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
