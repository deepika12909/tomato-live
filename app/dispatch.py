"""Dispatch: durable queue + worker + offer lifecycle.

Flow
  order -> READY      : row inserted into `jobs` in the same transaction as the status change
  worker (async task) : claims due jobs, picks the nearest online rider with free capacity,
                        inserts a 30 s PENDING offer
  rider accepts       : offer + order updated atomically; order.rider_id set
  offer not accepted  : sweeper marks it EXPIRED and re-queues the order for the next rider

Why double assignment cannot happen
  1. Every decision runs inside BEGIN IMMEDIATE, so SQLite serialises all writers.
  2. Partial unique index offers(order_id) WHERE status IN ('PENDING','ACCEPTED') means the
     database itself refuses a second live offer for one order.
  3. Accept re-checks order.status=READY AND rider_id IS NULL inside the transaction.
  4. Capacity = active assigned orders + PENDING offers is counted in the same transaction
     that inserts the offer / sets the rider, so two workers can't both take the last slot.
"""
import asyncio
import logging
import time

from . import config as cfg
from .db import add_event, conn, new_id, tx
from .errors import AppError
from .geo import geo
from .live import assignments, hub, eta_seconds, rider_point

log = logging.getLogger("tomato.dispatch")
ACTIVE = ("READY", "PICKED_UP")


def enqueue(c, order_id: str, delay: float = 0.0) -> None:
    c.execute(
        "INSERT INTO jobs(order_id, run_at, attempts) VALUES (?,?,0) "
        "ON CONFLICT(order_id) DO UPDATE SET run_at=excluded.run_at",
        (order_id, time.time() + delay),
    )


def rider_load(c, rider_id: str) -> int:
    assigned = c.execute(
        "SELECT COUNT(*) FROM orders WHERE rider_id=? AND status IN ('READY','PICKED_UP')", (rider_id,)
    ).fetchone()[0]
    pending = c.execute("SELECT COUNT(*) FROM offers WHERE rider_id=? AND status='PENDING'", (rider_id,)).fetchone()[0]
    return assigned + pending


def _capacity(c, rider_id: str) -> int:
    r = c.execute("SELECT capacity FROM users WHERE id=? AND role='rider'", (rider_id,)).fetchone()
    return r["capacity"] if r else 0


class Dispatcher:
    def __init__(self) -> None:
        self._loop: asyncio.AbstractEventLoop | None = None
        self._wake: asyncio.Event | None = None
        self._tasks: list[asyncio.Task] = []
        self._running = False

    # ---- lifecycle -------------------------------------------------------
    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._wake = asyncio.Event()
        self._running = True
        self._tasks = [self._loop.create_task(self._run()), self._loop.create_task(self._housekeeping())]

    async def stop(self) -> None:
        self._running = False
        for t in self._tasks:
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await asyncio.to_thread(flush_locations)

    def wake(self) -> None:
        if self._loop and self._wake:
            self._loop.call_soon_threadsafe(self._wake.set)

    # ---- worker loop -----------------------------------------------------
    async def _run(self) -> None:
        while self._running:
            jobs: list = []
            try:
                await asyncio.to_thread(self.sweep)
                jobs = await asyncio.to_thread(self.claim_jobs, cfg.DISPATCH_BATCH)
                if jobs:
                    res = await asyncio.gather(*(asyncio.to_thread(self.process, j) for j in jobs),
                                               return_exceptions=True)
                    for r in res:
                        if isinstance(r, Exception):
                            log.error("dispatch job failed: %r", r)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("dispatch loop error")
                await asyncio.sleep(1)
            if len(jobs) < cfg.DISPATCH_BATCH:
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=0.5)
                except asyncio.TimeoutError:
                    pass
                self._wake.clear()

    async def _housekeeping(self) -> None:
        n = 0
        while self._running:
            await asyncio.sleep(cfg.LOCATION_FLUSH_SECONDS)
            try:
                await asyncio.to_thread(flush_locations)
                n += 1
                if n % 10 == 0:
                    geo.evict_stale()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("housekeeping error")

    # ---- queue -----------------------------------------------------------
    def claim_jobs(self, limit: int) -> list[tuple[str, int]]:
        c = conn()
        now = time.time()
        if not c.execute("SELECT 1 FROM jobs WHERE run_at<=? LIMIT 1", (now,)).fetchone():
            return []
        with tx() as c:
            rows = c.execute("SELECT order_id, attempts FROM jobs WHERE run_at<=? ORDER BY run_at LIMIT ?",
                             (now, limit)).fetchall()
            for r in rows:   # lease: if this worker dies, the job becomes due again
                c.execute("UPDATE jobs SET run_at=? WHERE order_id=?", (now + cfg.JOB_LEASE_SECONDS, r["order_id"]))
        return [(r["order_id"], r["attempts"]) for r in rows]

    def process(self, job: tuple[str, int]) -> None:
        order_id, attempts = job
        c = conn()
        o = c.execute("SELECT status, rider_id, pickup_lat, pickup_lng FROM orders WHERE id=?", (order_id,)).fetchone()
        if not o or o["status"] != "READY" or o["rider_id"]:
            c.execute("DELETE FROM jobs WHERE order_id=?", (order_id,))
            return
        radius = min(cfg.DISPATCH_RADIUS_M + attempts * cfg.DISPATCH_RADIUS_STEP_M, cfg.DISPATCH_MAX_RADIUS_M)
        tried = {r[0] for r in c.execute("SELECT rider_id FROM offers WHERE order_id=?", (order_id,))}
        cands = geo.nearest(o["pickup_lat"], o["pickup_lng"], radius, cfg.DISPATCH_CANDIDATES, exclude=tried)
        if not cands and tried:   # everybody nearby already said no/expired once: let them be asked again
            cands = geo.nearest(o["pickup_lat"], o["pickup_lng"], radius, cfg.DISPATCH_CANDIDATES)
        with tx() as c:
            o = c.execute("SELECT status, rider_id FROM orders WHERE id=?", (order_id,)).fetchone()
            if not o or o["status"] != "READY" or o["rider_id"] or c.execute(
                    "SELECT 1 FROM offers WHERE order_id=? AND status IN ('PENDING','ACCEPTED')", (order_id,)).fetchone():
                c.execute("DELETE FROM jobs WHERE order_id=?", (order_id,))
                return
            now = time.time()
            for rid, dist in cands:
                if not geo.is_online(rid, now) or rider_load(c, rid) >= _capacity(c, rid):
                    continue
                oid = new_id("off")
                c.execute("INSERT INTO offers(id, order_id, rider_id, status, created_at, expires_at) VALUES (?,?,?,?,?,?)",
                          (oid, order_id, rid, "PENDING", now, now + cfg.OFFER_TTL_SECONDS))
                add_event(c, order_id, "offer_made", {"offer_id": oid, "rider_id": rid, "distance_m": round(dist)})
                c.execute("DELETE FROM jobs WHERE order_id=?", (order_id,))
                return
            c.execute("UPDATE jobs SET attempts=attempts+1, run_at=? WHERE order_id=?",
                      (now + cfg.DISPATCH_RETRY_SECONDS, order_id))

    def sweep(self) -> None:
        """Expire PENDING offers that timed out or whose rider went silent; re-queue the order."""
        c = conn()
        pend = c.execute("SELECT id, order_id, rider_id, expires_at FROM offers WHERE status='PENDING'").fetchall()
        now = time.time()
        stale = [p for p in pend if p["expires_at"] <= now or not geo.is_online(p["rider_id"], now)]
        if not stale:
            return
        with tx() as c:
            for p in stale:
                if c.execute("UPDATE offers SET status='EXPIRED', responded_at=? WHERE id=? AND status='PENDING'",
                             (now, p["id"])).rowcount:
                    add_event(c, p["order_id"], "offer_expired", {"offer_id": p["id"], "rider_id": p["rider_id"]})
                    _requeue_if_needed(c, p["order_id"])
        self.wake()


def _requeue_if_needed(c, order_id: str) -> None:
    o = c.execute("SELECT status, rider_id FROM orders WHERE id=?", (order_id,)).fetchone()
    if o and o["status"] == "READY" and not o["rider_id"]:
        enqueue(c, order_id)


def flush_locations() -> None:
    rows = geo.drain_dirty()
    if not rows:
        return
    with tx() as c:
        c.executemany(
            "INSERT INTO rider_locations(rider_id, lat, lng, ts) VALUES (?,?,?,?) "
            "ON CONFLICT(rider_id) DO UPDATE SET lat=excluded.lat, lng=excluded.lng, ts=excluded.ts",
            [(r, lat, lng, ts) for r, lat, lng, ts in rows],
        )


# ---- rider-facing offer actions ----------------------------------------------------

def accept_offer(rider_id: str, offer_id: str) -> dict:
    """Atomic accept. Late accepts (after expires_at) lose: 410 OFFER_EXPIRED."""
    fail: AppError | None = None
    result: dict | None = None
    with tx() as c:
        off = c.execute("SELECT * FROM offers WHERE id=?", (offer_id,)).fetchone()
        if not off or off["rider_id"] != rider_id:
            raise AppError(404, "OFFER_NOT_FOUND", "Offer not found")
        now = time.time()
        oid = off["order_id"]
        if off["status"] == "ACCEPTED":                       # idempotent retry
            return {"offer_id": offer_id, "order_id": oid, "status": "ACCEPTED"}
        if off["status"] in ("EXPIRED",) or (off["status"] == "PENDING" and off["expires_at"] <= now):
            if off["status"] == "PENDING":
                c.execute("UPDATE offers SET status='EXPIRED', responded_at=? WHERE id=?", (now, offer_id))
                add_event(c, oid, "offer_expired", {"offer_id": offer_id, "rider_id": rider_id, "late_accept": True})
                _requeue_if_needed(c, oid)
            fail = AppError(410, "OFFER_EXPIRED", "Offer expired; the order was released to the next rider")
        elif off["status"] != "PENDING":
            fail = AppError(409, "OFFER_NOT_AVAILABLE", f"Offer is {off['status']}")
        else:
            o = c.execute("SELECT * FROM orders WHERE id=?", (oid,)).fetchone()
            assigned = c.execute("SELECT COUNT(*) FROM orders WHERE rider_id=? AND status IN ('READY','PICKED_UP')",
                                 (rider_id,)).fetchone()[0]
            if o["status"] != "READY" or o["rider_id"]:
                c.execute("UPDATE offers SET status='CANCELLED', responded_at=? WHERE id=?", (now, offer_id))
                fail = AppError(409, "OFFER_NOT_AVAILABLE", "Order is no longer available")
            elif assigned >= _capacity(c, rider_id):
                c.execute("UPDATE offers SET status='CANCELLED', responded_at=? WHERE id=?", (now, offer_id))
                _requeue_if_needed(c, oid)
                fail = AppError(409, "CAPACITY_EXCEEDED", "Rider is at capacity")
            else:
                c.execute("UPDATE offers SET status='ACCEPTED', responded_at=? WHERE id=?", (now, offer_id))
                c.execute("UPDATE orders SET rider_id=?, updated_at=? WHERE id=? AND rider_id IS NULL", (rider_id, now, oid))
                c.execute("DELETE FROM jobs WHERE order_id=?", (oid,))
                add_event(c, oid, "assigned", {"rider_id": rider_id, "offer_id": offer_id})
                result = {"offer_id": offer_id, "order_id": oid, "status": "ACCEPTED"}
                pickup, drop, status = (o["pickup_lat"], o["pickup_lng"]), (o["drop_lat"], o["drop_lng"]), o["status"]
    if fail:
        dispatcher.wake()
        raise fail
    assignments.assign(rider_id, result["order_id"], status, pickup, drop)
    rp = rider_point(rider_id)
    hub.publish(result["order_id"], "status", {
        "order_id": result["order_id"], "status": status, "event": "rider_assigned", "rider_id": rider_id,
        "rider_location": {"lat": rp[0], "lng": rp[1]} if rp else None,
        "eta_seconds": eta_seconds(status, rp, pickup, drop)})
    return result


def decline_offer(rider_id: str, offer_id: str) -> dict:
    with tx() as c:
        off = c.execute("SELECT * FROM offers WHERE id=?", (offer_id,)).fetchone()
        if not off or off["rider_id"] != rider_id:
            raise AppError(404, "OFFER_NOT_FOUND", "Offer not found")
        if off["status"] != "PENDING":
            raise AppError(409, "OFFER_NOT_AVAILABLE", f"Offer is {off['status']}")
        c.execute("UPDATE offers SET status='DECLINED', responded_at=? WHERE id=?", (time.time(), offer_id))
        add_event(c, off["order_id"], "offer_declined", {"offer_id": offer_id, "rider_id": rider_id})
        _requeue_if_needed(c, off["order_id"])
    dispatcher.wake()
    return {"offer_id": offer_id, "status": "DECLINED"}


dispatcher = Dispatcher()
