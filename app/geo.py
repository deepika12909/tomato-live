"""In-memory rider location index.

Pings (every ~5s per rider, ~20/s at 100 riders, ~10k/s at 50k riders) never touch the
database on the request path: they update a dict + a ~1.1 km grid and mark the rider
dirty. A background task batch-upserts dirty rows once a second. Nearest-rider queries
scan only the grid cells inside the radius.

Production scale path: swap this class for Redis GEOADD/GEOSEARCH (same four methods).
"""
import math
import threading
import time
from collections import defaultdict

from . import config as cfg

CELL = 0.01  # degrees (~1.1 km)


def haversine(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def _cell(lat: float, lng: float) -> tuple[int, int]:
    return (math.floor(lat / CELL), math.floor(lng / CELL))


class GeoIndex:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._pos: dict[str, tuple[float, float, float]] = {}
        self._cells: dict[tuple[int, int], set[str]] = defaultdict(set)
        self._cell_of: dict[str, tuple[int, int]] = {}
        self._dirty: set[str] = set()

    def update(self, rid: str, lat: float, lng: float, ts: float | None = None, persist: bool = True) -> None:
        ts = ts or time.time()
        cell = _cell(lat, lng)
        with self._lock:
            old = self._cell_of.get(rid)
            if old != cell:
                if old is not None:
                    self._cells[old].discard(rid)
                self._cells[cell].add(rid)
                self._cell_of[rid] = cell
            self._pos[rid] = (lat, lng, ts)
            if persist:
                self._dirty.add(rid)

    def get(self, rid: str):
        return self._pos.get(rid)

    def is_online(self, rid: str, now: float | None = None) -> bool:
        p = self._pos.get(rid)
        return p is not None and p[2] >= (now or time.time()) - cfg.OFFLINE_AFTER_SECONDS

    def nearest(self, lat: float, lng: float, radius_m: float, limit: int = 15,
                exclude: set[str] | frozenset = frozenset(), now: float | None = None) -> list[tuple[str, float]]:
        now = now or time.time()
        fresh = now - cfg.OFFLINE_AFTER_SECONDS
        dlat = math.ceil(radius_m / (111_000 * CELL))
        dlng = math.ceil(radius_m / (111_000 * max(math.cos(math.radians(lat)), 0.1) * CELL))
        cy, cx = _cell(lat, lng)
        out: list[tuple[str, float]] = []
        with self._lock:
            for y in range(cy - dlat, cy + dlat + 1):
                for x in range(cx - dlng, cx + dlng + 1):
                    for rid in self._cells.get((y, x), ()):
                        if rid in exclude:
                            continue
                        plat, plng, ts = self._pos[rid]
                        if ts < fresh:
                            continue
                        d = haversine(lat, lng, plat, plng)
                        if d <= radius_m:
                            out.append((rid, d))
        out.sort(key=lambda t: t[1])
        return out[:limit]

    def evict_stale(self, now: float | None = None) -> int:
        """Drop silent riders from the grid so it does not grow forever. Position stays in _pos."""
        cutoff = (now or time.time()) - cfg.OFFLINE_AFTER_SECONDS
        n = 0
        with self._lock:
            for rid, (_, _, ts) in list(self._pos.items()):
                if ts < cutoff and rid in self._cell_of:
                    self._cells[self._cell_of.pop(rid)].discard(rid)
                    n += 1
        return n

    def drain_dirty(self) -> list[tuple[str, float, float, float]]:
        with self._lock:
            ids, self._dirty = self._dirty, set()
            return [(r, *self._pos[r]) for r in ids]

    def online_count(self) -> int:
        cutoff = time.time() - cfg.OFFLINE_AFTER_SECONDS
        return sum(1 for p in list(self._pos.values()) if p[2] >= cutoff)


geo = GeoIndex()
