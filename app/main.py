"""Tomato Live - one deployable, clear modules:
  auth / orders (state machine, SSE) / riders (pings, offers) / dispatch (queue worker)
  / payments (webhook) / support (AI) / admin (eval hooks, invariants)
Run with ONE worker process: the geo index and SSE hub are in-memory (see ARCHITECTURE.md)."""
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from . import admin, auth, config as cfg, orders, payments, riders, support
from .db import conn, init_db
from .dispatch import dispatcher
from .errors import install
from .geo import geo
from .live import assignments, hub
from .ratelimit import RateLimitMiddleware

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def warm_state() -> None:
    c = conn()
    for r in c.execute("SELECT rider_id, lat, lng, ts FROM rider_locations"):
        geo.update(r["rider_id"], r["lat"], r["lng"], r["ts"], persist=False)
    for o in c.execute("SELECT id, status, rider_id, pickup_lat, pickup_lng, drop_lat, drop_lng FROM orders "
                       "WHERE rider_id IS NOT NULL AND status IN ('READY','PICKED_UP')"):
        assignments.assign(o["rider_id"], o["id"], o["status"], (o["pickup_lat"], o["pickup_lng"]), (o["drop_lat"], o["drop_lng"]))


@asynccontextmanager
async def lifespan(app: FastAPI):
    import asyncio
    init_db()
    auth.seed_admin()
    warm_state()
    hub.loop = asyncio.get_running_loop()
    await dispatcher.start()
    yield
    await dispatcher.stop()


app = FastAPI(
    title="Tomato Live API",
    version="1.0.0",
    description="Order dispatch and live tracking backend. Roles: customer, restaurant, rider, admin (JWT). "
                "Errors: `{\"error\": {\"code\", \"message\", \"details?\"}}`. Live tracking: `GET /api/orders/{id}/track` (SSE).",
    lifespan=lifespan,
)
install(app)
app.add_middleware(RateLimitMiddleware)
for r in (auth.router, orders.router, riders.router, payments.router, support.router, admin.router):
    app.include_router(r)


@app.get("/api/health", tags=["meta"])
def health():
    return {"ok": True, "riders_online": geo.online_count(), "eval_hooks": cfg.EVAL_ENABLED}
