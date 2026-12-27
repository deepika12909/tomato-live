"""Eval/test hooks + admin invariant check."""
import random
import time

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from . import config as cfg
from .auth import issue_token, require
from .db import conn, new_id, tx
from .errors import AppError
from .geo import geo

router = APIRouter(prefix="/api", tags=["admin"])


class Near(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class ActorsIn(BaseModel):
    riders: int = Field(0, ge=0, le=2000)
    restaurants: int = Field(0, ge=0, le=2000)
    customers: int = Field(0, ge=0, le=5000)
    near: Near = Near(lat=12.9716, lng=77.5946)
    rider_capacity: int = Field(2, ge=1, le=6)


@router.post("/eval/actors", tags=["eval"], summary="Test hook: create actors with tokens (needs EVAL_ENABLED=1)")
def make_actors(body: ActorsIn):
    if not cfg.EVAL_ENABLED:
        raise AppError(404, "NOT_FOUND", "Not Found")
    now = time.time()
    rows, out = [], {"riders": [], "restaurants": [], "customers": []}
    jitter = lambda: random.uniform(-0.012, 0.012)  # ~1.3 km box around `near`
    for kind, role, prefix, n in (("riders", "rider", "rdr", body.riders), ("restaurants", "restaurant", "res", body.restaurants),
                                  ("customers", "customer", "cus", body.customers)):
        for i in range(n):
            uid, lat, lng = new_id(prefix), body.near.lat + jitter(), body.near.lng + jitter()
            cap = body.rider_capacity if role == "rider" else 2
            rows.append((uid, role, f"{role}-{i}", lat, lng, cap, now))
            item = {"id": uid, "token": issue_token(uid, role)}
            if role == "rider":
                item["capacity"] = cap
                geo.update(uid, lat, lng, now)           # starts online; goes offline after 60 s of silence
            out[kind].append(item)
    with tx() as c:
        c.executemany("INSERT INTO users(id, role, name, lat, lng, capacity, created_at) VALUES (?,?,?,?,?,?,?)", rows)
    return out


@router.get("/admin/invariants", summary="Checks double-assignment and capacity invariants straight from the DB")
def invariants(_=Depends(require("admin"))):
    c = conn()
    multi_offer = c.execute("SELECT order_id, COUNT(*) n FROM offers WHERE status IN ('PENDING','ACCEPTED') GROUP BY order_id HAVING n>1").fetchall()
    over_cap = c.execute(
        "SELECT u.id, u.capacity, COUNT(o.id) n FROM users u JOIN orders o ON o.rider_id=u.id "
        "AND o.status IN ('READY','PICKED_UP') WHERE u.role='rider' GROUP BY u.id HAVING n>u.capacity").fetchall()
    mismatch = c.execute(
        "SELECT o.id FROM orders o LEFT JOIN offers f ON f.order_id=o.id AND f.status='ACCEPTED' "
        "WHERE o.rider_id IS NOT NULL AND (f.rider_id IS NULL OR f.rider_id!=o.rider_id)").fetchall()
    return {"orders_with_multiple_live_offers": len(multi_offer), "riders_over_capacity": len(over_cap),
            "orders_rider_mismatch": len(mismatch),
            "ok": not (multi_offer or over_cap or mismatch),
            "riders_online": geo.online_count(),
            "orders_total": c.execute("SELECT COUNT(*) FROM orders").fetchone()[0],
            "orders_assigned": c.execute("SELECT COUNT(*) FROM orders WHERE rider_id IS NOT NULL").fetchone()[0]}
