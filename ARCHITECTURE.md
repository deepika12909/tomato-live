# Architecture

```
HTTP (FastAPI, sync handlers in a threadpool)            background (asyncio tasks in the same process)
  auth | orders | riders | payments | support | admin       dispatch worker  <- jobs table (durable queue)
        |            |          |                            housekeeping: flush locations, evict stale riders
        v            v          v
   SQLite (WAL)   GeoIndex (memory grid)   Hub (SSE pub/sub)
```
Modules: `orders.py` (create, state machine, SSE), `riders.py` (pings, offers API), `dispatch.py` (queue, worker, offer lifecycle), `geo.py`, `live.py` (ETA, hub, rider->order registry), `payments.py`, `support.py`, `auth.py`, `db.py`, `admin.py` (test hooks, invariants).

## How double assignment is prevented
Four layers, any one of which is enough for the "one rider per order" rule:
1. **Serialised writers.** Every dispatch decision runs in `BEGIN IMMEDIATE`, so SQLite lets one writer at a time through (also across processes).
2. **Partial unique index** `offers(order_id) WHERE status IN ('PENDING','ACCEPTED')`: the database refuses a second live offer for an order.
3. **Accept re-checks** `order.status='READY' AND rider_id IS NULL` inside its transaction, and sets `rider_id` with `... WHERE rider_id IS NULL`.
4. **Capacity** = assigned active orders + PENDING offers, counted in the same transaction that creates the offer, and re-counted (assigned only) at accept. Two workers cannot both take a rider's last slot, so a rider never exceeds capacity.
Dispatch is never in an HTTP request: READY inserts a row in `jobs` in the same transaction as the status change (transactional outbox), the worker claims due jobs with a lease (a crashed worker's job becomes due again), and an offer is a row with `expires_at = now + 30 s`.
`GET /api/admin/invariants` verifies all of this from the data after any load run.

## Accept after the timeout
The sweeper (every <=0.5 s) marks overdue PENDING offers `EXPIRED` and re-queues the order, which goes to the next nearest rider (earlier riders are excluded unless nobody else is left). A rider who accepts late hits the check `expires_at <= now` inside the accept transaction (even if the sweeper has not run yet) and gets `410 OFFER_EXPIRED`; the order is not assigned to them. If the order was meanwhile taken or cancelled it is `409 OFFER_NOT_AVAILABLE`. A repeated accept of an already-accepted offer is an idempotent `200`. Offers also expire early if the rider goes silent for 60 s.

## How location writes scale
A ping does not touch the database: it updates a dict and a ~1.1 km grid cell, and marks the rider dirty. A background task upserts the dirty riders in one batched transaction per second (so DB write rate is ~1 tx/s regardless of ping rate; each rider is written at most once per second). Nearest-rider queries read only the grid cells inside the radius, and online/offline is `now - last_ping <= 60 s`, computed at read time; silent riders are evicted from the grid periodically. Pings fan out to SSE subscribers only for riders with active orders (in-memory registry).
At 50k orders/day the real load is small (100 riders pinging every 5 s is 20 req/s). To go to many thousands of riders or several app servers: replace `GeoIndex` with Redis `GEOADD/GEOSEARCH` (same four methods: update, nearest, get, is_online), and replace `Hub` with Redis pub/sub. Dispatch correctness already lives in the database, so it does not change.

## Known limits (deliberate for a single deployable)
- One process: geo index and SSE hub are in memory; run `--workers 1`. After a restart riders reappear on their next ping (last positions are reloaded from SQLite but are stale after 60 s).
- SQLite is a single writer. Fine for the stated 50k orders/day (a peak of a few writes per second); Postgres (`SELECT ... FOR UPDATE SKIP LOCKED` on jobs, same partial unique index) is the next step.
- Riders learn about offers by polling `GET /api/riders/:id/offers` (the required contract), not push.
- An assigned rider who goes offline is flagged in delay analysis (`RIDER_OFFLINE`) but the order is not auto-reassigned.
- Mock payments: `payment.failed` marks the order's payment failed but does not auto-cancel it.
