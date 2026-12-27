"""SQLite storage (WAL). One connection per thread; every write goes through tx()
which opens BEGIN IMMEDIATE, so writers are serialised by the database itself.
That serialisation is what makes dispatch safe: capacity checks and assignments
happen inside one write transaction."""
import json
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager

from . import config as cfg

_local = threading.local()

SCHEMA = """
CREATE TABLE IF NOT EXISTS users (
  id TEXT PRIMARY KEY,
  role TEXT NOT NULL CHECK (role IN ('customer','restaurant','rider','admin')),
  name TEXT NOT NULL,
  password_hash TEXT,
  lat REAL, lng REAL,
  capacity INTEGER NOT NULL DEFAULT 2,
  created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS rider_locations (
  rider_id TEXT PRIMARY KEY, lat REAL NOT NULL, lng REAL NOT NULL, ts REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS orders (
  id TEXT PRIMARY KEY,
  customer_id TEXT NOT NULL,
  restaurant_id TEXT NOT NULL,
  status TEXT NOT NULL,
  payment_status TEXT NOT NULL DEFAULT 'PENDING',
  total REAL NOT NULL,
  items TEXT NOT NULL,
  pickup_lat REAL NOT NULL, pickup_lng REAL NOT NULL,
  drop_lat REAL NOT NULL, drop_lng REAL NOT NULL,
  rider_id TEXT,
  idem_key TEXT, idem_hash TEXT,
  cancelled_by TEXT, cancel_reason TEXT,
  created_at REAL NOT NULL, updated_at REAL NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS orders_idem ON orders(customer_id, idem_key) WHERE idem_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS orders_rider ON orders(rider_id, status);
CREATE INDEX IF NOT EXISTS orders_customer ON orders(customer_id, created_at);
CREATE INDEX IF NOT EXISTS orders_restaurant ON orders(restaurant_id, status);
CREATE TABLE IF NOT EXISTS order_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  order_id TEXT NOT NULL, type TEXT NOT NULL, data TEXT, ts REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS events_order ON order_events(order_id, id);
CREATE TABLE IF NOT EXISTS offers (
  id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL, rider_id TEXT NOT NULL,
  status TEXT NOT NULL,            -- PENDING | ACCEPTED | EXPIRED | DECLINED | CANCELLED
  created_at REAL NOT NULL, expires_at REAL NOT NULL, responded_at REAL
);
-- Hard guarantee: an order can never have two live offers / two riders.
CREATE UNIQUE INDEX IF NOT EXISTS offers_one_open_per_order
  ON offers(order_id) WHERE status IN ('PENDING','ACCEPTED');
CREATE INDEX IF NOT EXISTS offers_rider ON offers(rider_id, status);
CREATE INDEX IF NOT EXISTS offers_pending ON offers(status, expires_at);
-- Durable dispatch queue (outbox). One row per order waiting for an offer.
CREATE TABLE IF NOT EXISTS jobs (
  order_id TEXT PRIMARY KEY, run_at REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS jobs_due ON jobs(run_at);
CREATE TABLE IF NOT EXISTS payment_events (
  id TEXT PRIMARY KEY, order_id TEXT, type TEXT, received_at REAL NOT NULL
);
"""


def conn() -> sqlite3.Connection:
    c = getattr(_local, "c", None)
    if c is None:
        c = sqlite3.connect(cfg.DB_PATH, isolation_level=None, timeout=30, check_same_thread=False)
        c.row_factory = sqlite3.Row
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("PRAGMA synchronous=NORMAL")
        c.execute("PRAGMA busy_timeout=30000")
        _local.c = c
    return c


@contextmanager
def tx():
    c = conn()
    c.execute("BEGIN IMMEDIATE")
    try:
        yield c
        c.execute("COMMIT")
    except BaseException:
        c.execute("ROLLBACK")
        raise


def init_db() -> None:
    import os
    os.makedirs(os.path.dirname(os.path.abspath(cfg.DB_PATH)), exist_ok=True)
    conn().executescript(SCHEMA)


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


def add_event(c: sqlite3.Connection, order_id: str, type_: str, data: dict | None = None) -> None:
    c.execute(
        "INSERT INTO order_events(order_id, type, data, ts) VALUES (?,?,?,?)",
        (order_id, type_, json.dumps(data) if data else None, time.time()),
    )
