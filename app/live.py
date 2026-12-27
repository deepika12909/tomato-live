"""Realtime pieces: ETA model, registry of active assignments, SSE pub/sub hub."""
import asyncio
import threading
from collections import defaultdict

from .geo import geo, haversine

SPEED_MPS = 5.5          # ~20 km/h average urban scooter speed
ROAD_FACTOR = 1.3        # straight line -> road distance
HANDOVER_S = 120         # time at the restaurant counter
DISPATCH_BUFFER_S = 240  # expected wait to get a rider
PREP_S = 600             # default prep time before READY


def _travel(a: tuple[float, float], b: tuple[float, float]) -> float:
    return haversine(a[0], a[1], b[0], b[1]) * ROAD_FACTOR / SPEED_MPS


def eta_seconds(status: str, rider_pos, pickup, drop) -> int | None:
    """Seconds until delivery. Uses the live rider position when there is one."""
    if status in ("DELIVERED", "CANCELLED"):
        return None
    leg2 = _travel(pickup, drop)
    if status == "PICKED_UP":
        return int(_travel(rider_pos, drop) if rider_pos else leg2)
    if status == "READY":
        if rider_pos:
            return int(_travel(rider_pos, pickup) + HANDOVER_S + leg2)
        return int(DISPATCH_BUFFER_S + HANDOVER_S + leg2)
    return int(PREP_S + DISPATCH_BUFFER_S + HANDOVER_S + leg2)


class Assignments:
    """rider_id -> {order_id: ctx}. Lets the location endpoint fan a ping out to the
    right orders without touching the database."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._by_rider: dict[str, dict[str, dict]] = defaultdict(dict)
        self._rider_of: dict[str, str] = {}

    def assign(self, rider_id: str, order_id: str, status: str, pickup, drop) -> None:
        with self._lock:
            self._by_rider[rider_id][order_id] = {"status": status, "pickup": pickup, "drop": drop}
            self._rider_of[order_id] = rider_id

    def set_status(self, order_id: str, status: str) -> None:
        with self._lock:
            r = self._rider_of.get(order_id)
            if r and order_id in self._by_rider[r]:
                self._by_rider[r][order_id]["status"] = status

    def release(self, order_id: str) -> None:
        with self._lock:
            r = self._rider_of.pop(order_id, None)
            if r:
                self._by_rider[r].pop(order_id, None)

    def for_rider(self, rider_id: str) -> list[tuple[str, dict]]:
        with self._lock:
            return [(oid, dict(c)) for oid, c in self._by_rider.get(rider_id, {}).items()]


assignments = Assignments()


class Hub:
    """Per-order pub/sub. publish() is thread-safe (called from worker threads)."""

    def __init__(self) -> None:
        self.loop: asyncio.AbstractEventLoop | None = None
        self._subs: dict[str, set[asyncio.Queue]] = defaultdict(set)
        self._lock = threading.Lock()

    def subscribe(self, order_id: str) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=200)
        with self._lock:
            self._subs[order_id].add(q)
        return q

    def unsubscribe(self, order_id: str, q: asyncio.Queue) -> None:
        with self._lock:
            self._subs[order_id].discard(q)
            if not self._subs[order_id]:
                self._subs.pop(order_id, None)

    def publish(self, order_id: str, event: str, data: dict) -> None:
        with self._lock:
            has = bool(self._subs.get(order_id))
        if has and self.loop is not None:
            self.loop.call_soon_threadsafe(self._deliver, order_id, event, data)

    def _deliver(self, order_id: str, event: str, data: dict) -> None:
        with self._lock:
            qs = list(self._subs.get(order_id, ()))
        for q in qs:
            if q.full():          # slow consumer: drop the oldest event, keep the stream live
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            q.put_nowait((event, data))


hub = Hub()


def rider_point(rider_id: str | None):
    if not rider_id or not geo.is_online(rider_id):
        return None
    p = geo.get(rider_id)
    return (p[0], p[1])
