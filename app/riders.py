"""Rider endpoints: location ingestion and offers."""
import time

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from .auth import Principal, require
from .db import conn
from .dispatch import accept_offer, decline_offer, rider_load
from .errors import AppError
from .geo import geo
from .live import assignments, eta_seconds, hub

router = APIRouter(prefix="/api/riders", tags=["riders"])


class LocationIn(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


def _own(rider_id: str, p: Principal) -> None:
    if p.role == "rider" and p.id != rider_id:
        raise AppError(403, "FORBIDDEN", "Riders can only act on themselves")
    if p.role == "admin" and not conn().execute("SELECT 1 FROM users WHERE id=? AND role='rider'", (rider_id,)).fetchone():
        raise AppError(404, "RIDER_NOT_FOUND", "Rider not found")


@router.post("/{rider_id}/location", summary="Location ping (every ~5 s). Silent for 60 s => offline")
def ping(rider_id: str, body: LocationIn, p: Principal = Depends(require("rider", "admin"))):
    _own(rider_id, p)
    ts = time.time()
    geo.update(rider_id, body.lat, body.lng, ts)            # memory only; batch-flushed to the DB
    for order_id, ctx in assignments.for_rider(rider_id):
        hub.publish(order_id, "location", {
            "order_id": order_id, "status": ctx["status"], "rider_id": rider_id,
            "lat": body.lat, "lng": body.lng, "ts": ts,
            "eta_seconds": eta_seconds(ctx["status"], (body.lat, body.lng), ctx["pickup"], ctx["drop"])})
    return {"ok": True, "online": True}


@router.get("/{rider_id}", summary="Rider state")
def rider_state(rider_id: str, p: Principal = Depends(require("rider", "admin"))):
    _own(rider_id, p)
    u = conn().execute("SELECT capacity FROM users WHERE id=?", (rider_id,)).fetchone()
    pos = geo.get(rider_id)
    return {"id": rider_id, "capacity": u["capacity"] if u else None, "online": geo.is_online(rider_id),
            "load": rider_load(conn(), rider_id),
            "location": {"lat": pos[0], "lng": pos[1], "ts": pos[2]} if pos else None}


@router.get("/{rider_id}/offers", summary="Open offers for this rider")
def offers(rider_id: str, p: Principal = Depends(require("rider", "admin"))):
    _own(rider_id, p)
    rows = conn().execute(
        "SELECT f.id, f.order_id, f.expires_at, o.pickup_lat, o.pickup_lng, o.drop_lat, o.drop_lng, o.total "
        "FROM offers f JOIN orders o ON o.id=f.order_id "
        "WHERE f.rider_id=? AND f.status='PENDING' AND f.expires_at>? ORDER BY f.created_at", (rider_id, time.time())).fetchall()
    return {"offers": [{"offer_id": r["id"], "order_id": r["order_id"],
                        "expires_in_seconds": round(r["expires_at"] - time.time(), 1),
                        "pickup": {"lat": r["pickup_lat"], "lng": r["pickup_lng"]},
                        "delivery": {"lat": r["drop_lat"], "lng": r["drop_lng"]}, "total": r["total"]} for r in rows]}


@router.post("/{rider_id}/offers/{offer_id}/accept", summary="Accept an offer (410 if it already expired)")
def accept(rider_id: str, offer_id: str, p: Principal = Depends(require("rider", "admin"))):
    _own(rider_id, p)
    return accept_offer(rider_id, offer_id)


@router.post("/{rider_id}/offers/{offer_id}/decline", summary="Decline an offer")
def decline(rider_id: str, offer_id: str, p: Principal = Depends(require("rider", "admin"))):
    _own(rider_id, p)
    return decline_offer(rider_id, offer_id)
