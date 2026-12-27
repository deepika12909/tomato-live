#!/usr/bin/env python3
"""Load simulator: N orders, M moving riders, zero-double-assignment check.

  python scripts/simulate.py --base http://localhost:8000 --orders 200 --riders 100 --duration 120

Needs EVAL_ENABLED=1 on the server and the admin password (for the invariant check).
Riders ping every --ping seconds, move toward the restaurant, then the customer, and
accept offers like a real app. Orders are paid through the signed webhook.
"""
import argparse, asyncio, hashlib, hmac, json, math, random, time

import httpx

p = argparse.ArgumentParser()
p.add_argument("--base", default="http://localhost:8000")
p.add_argument("--orders", type=int, default=200)
p.add_argument("--riders", type=int, default=100)
p.add_argument("--duration", type=float, default=120, help="seconds over which orders arrive")
p.add_argument("--ping", type=float, default=5.0)
p.add_argument("--speed-mps", type=float, default=60.0, help="simulated rider speed (fast so the run finishes)")
p.add_argument("--secret", default="whsec_aiopen_r2_test")
p.add_argument("--admin-password", default="admin-change-me")
a = p.parse_args()
H = lambda t: {"Authorization": f"Bearer {t}"}
M = 111_000.0


def dist(a_, b_):
    return math.hypot((a_[0] - b_[0]) * M, (a_[1] - b_[1]) * M * math.cos(math.radians(a_[0])))


def step(pos, tgt, meters):
    d = dist(pos, tgt)
    if d <= meters:
        return tgt
    f = meters / d
    return (pos[0] + (tgt[0] - pos[0]) * f, pos[1] + (tgt[1] - pos[1]) * f)


async def main():
    near = {"lat": 12.9716, "lng": 77.5946}
    async with httpx.AsyncClient(base_url=a.base, timeout=60, limits=httpx.Limits(max_connections=200)) as c:
        w = (await c.post("/api/eval/actors", json={"riders": a.riders, "restaurants": 10, "customers": 40, "near": near, "rider_capacity": 2})).json()
        stats = {"created": 0, "delivered": 0, "accept_410": 0, "accepted": 0, "errors": 0}
        delivered_orders: set[str] = set()
        done = asyncio.Event()
        pos = {r["id"]: (near["lat"] + random.uniform(-.01, .01), near["lng"] + random.uniform(-.01, .01)) for r in w["riders"]}
        locks = {r["id"]: asyncio.Lock() for r in w["riders"]}   # one delivery at a time per rider

        async def rider(r):
            me, tasks, tok = r["id"], [], r["token"]
            while not done.is_set():
                await c.post(f"/api/riders/{me}/location", headers=H(tok), json={"lat": pos[me][0], "lng": pos[me][1]})
                offers = (await c.get(f"/api/riders/{me}/offers", headers=H(tok))).json().get("offers", [])
                for off in offers:
                    res = await c.post(f"/api/riders/{me}/offers/{off['offer_id']}/accept", headers=H(tok))
                    if res.status_code == 200:
                        stats["accepted"] += 1
                        tasks.append(asyncio.create_task(deliver(r, off)))
                    elif res.status_code == 410:
                        stats["accept_410"] += 1
                await asyncio.sleep(a.ping)

        async def deliver(r, off):
            me, tok = r["id"], r["token"]
            async with locks[me]:
                await _deliver(r, off)

        async def _deliver(r, off):
            me, tok = r["id"], r["token"]
            for tgt, status in ((off["pickup"], "PICKED_UP"), (off["delivery"], "DELIVERED")):
                t = (tgt["lat"], tgt["lng"])
                while dist(pos[me], t) > 5:
                    pos[me] = step(pos[me], t, a.speed_mps * a.ping)
                    await c.post(f"/api/riders/{me}/location", headers=H(tok), json={"lat": pos[me][0], "lng": pos[me][1]})
                    await asyncio.sleep(a.ping)
                res = await c.post(f"/api/orders/{off['order_id']}/status", headers=H(tok), json={"status": status})
                if res.status_code != 200:
                    stats["errors"] += 1
            stats["delivered"] += 1
            delivered_orders.add(off["order_id"])

        async def order(i):
            await asyncio.sleep(random.uniform(0, a.duration))
            cus, res = random.choice(w["customers"]), random.choice(w["restaurants"])
            r = await c.post("/api/orders", headers=H(cus["token"]) | {"Idempotency-Key": f"sim-{i}-{time.time()}"},
                             json={"restaurant_id": res["id"], "items": [{"name": "Biryani", "qty": random.randint(1, 3), "price": 120}]})
            if r.status_code != 201:
                stats["errors"] += 1
                return
            o = r.json(); stats["created"] += 1
            raw = json.dumps({"id": f"evt_sim_{o['id']}", "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": o["total"]}}).encode()
            ts = int(time.time())
            sig = hmac.new(a.secret.encode(), f"{ts}.".encode() + raw, hashlib.sha256).hexdigest()
            await c.post("/api/payments/webhook", content=raw, headers={"X-Signature": f"t={ts},v1={sig}"})
            await asyncio.sleep(random.uniform(1, 4))                              # prep time
            rr = await c.post(f"/api/orders/{o['id']}/status", headers=H(res["token"]), json={"status": "READY"})
            if rr.status_code != 200:
                stats["errors"] += 1

        rider_tasks = [asyncio.create_task(rider(r)) for r in w["riders"]]
        order_tasks = [asyncio.create_task(order(i)) for i in range(a.orders)]
        t0 = time.time()
        await asyncio.gather(*order_tasks)
        while len(delivered_orders) < a.orders and time.time() - t0 < a.duration * 4 + 120:
            await asyncio.sleep(2)
            print(f"t={time.time()-t0:5.0f}s created={stats['created']} accepted={stats['accepted']} delivered={stats['delivered']} 410s={stats['accept_410']}", flush=True)
        done.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)
        adm = (await c.post("/api/auth/login", json={"id": "admin", "password": a.admin_password})).json()["token"]
        inv = (await c.get("/api/admin/invariants", headers=H(adm))).json()
        print("\nRESULT", json.dumps({**stats, "invariants": inv}, indent=2))
        raise SystemExit(0 if inv["ok"] and stats["errors"] == 0 and stats["delivered"] == a.orders else 1)

asyncio.run(main())
