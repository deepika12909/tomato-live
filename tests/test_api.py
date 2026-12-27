import json, threading, time
from concurrent.futures import ThreadPoolExecutor

import httpx

from .conftest import auth, make_ready, place_paid, signed


def poll_offer(api, rider, order_id=None, timeout=8):
    end = time.time() + timeout
    while time.time() < end:
        offers = api.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider["token"])).json()["offers"]
        for o in offers:
            if order_id is None or o["order_id"] == order_id:
                return o
        time.sleep(0.2)
    return None


# ---------------- M1 auth / validation / errors
def test_auth_and_error_format(api, world):
    w = world()
    assert api.get("/api/orders/x").status_code == 401
    r = api.post("/api/orders", headers=auth(w["riders"][0]["token"]), json={})
    assert r.status_code == 403 and r.json()["error"]["code"] == "FORBIDDEN"
    r = api.post("/api/orders", headers=auth(w["customers"][0]["token"]), json={"restaurant_id": "x", "items": []})
    assert r.status_code == 422 and r.json()["error"]["code"] == "VALIDATION_ERROR"
    assert api.get("/api/orders/nope", headers=auth(w["customers"][0]["token"])).json()["error"]["code"] == "ORDER_NOT_FOUND"
    adm = api.post("/api/auth/login", json={"id": "admin", "password": "adminpw"})
    assert adm.status_code == 200 and adm.json()["role"] == "admin"
    assert api.get("/docs").status_code == 200


# ---------------- M2 state machine + idempotency
def test_state_machine(api, world):
    w = world()
    oid = place_paid(api, w)
    rest, cus = auth(w["restaurants"][0]["token"]), auth(w["customers"][0]["token"])
    assert api.get(f"/api/orders/{oid}", headers=cus).json()["status"] == "ACCEPTED"   # accepted after payment
    assert api.post(f"/api/orders/{oid}/status", headers=rest, json={"status": "DELIVERED"}).status_code == 403
    r = api.post(f"/api/orders/{oid}/status", headers=rest, json={"status": "PICKED_UP"})
    assert r.status_code in (403, 409)
    assert api.post(f"/api/orders/{oid}/status", headers=rest, json={"status": "READY"}).status_code == 200
    r = api.post(f"/api/orders/{oid}/status", headers=rest, json={"status": "ACCEPTED"})
    assert r.status_code == 200 or r.json()["error"]["code"] == "ILLEGAL_TRANSITION"
    r = api.post(f"/api/orders/{oid}/status", headers=cus, json={"status": "CANCELLED"})
    assert r.status_code == 409 and r.json()["error"]["code"] == "CANCELLATION_NOT_ALLOWED"   # customer can't cancel READY


def test_accept_requires_payment_and_cancel(api, world):
    w = world()
    cus, rest = w["customers"][0], w["restaurants"][0]
    o = api.post("/api/orders", headers=auth(cus["token"]), json={"restaurant_id": rest["id"], "items": [{"name": "x", "qty": 1, "price": 10}]}).json()
    r = api.post(f"/api/orders/{o['id']}/status", headers=auth(rest["token"]), json={"status": "ACCEPTED"})
    assert r.status_code == 402
    r = api.post(f"/api/orders/{o['id']}/status", headers=auth(cus["token"]), json={"status": "CANCELLED", "reason": "changed mind"})
    assert r.status_code == 200 and r.json()["status"] == "CANCELLED"
    assert api.post(f"/api/orders/{o['id']}/status", headers=auth(cus["token"]), json={"status": "CANCELLED"}).status_code == 409


def test_idempotent_create(api, world):
    w = world()
    cus, rest = w["customers"][0], w["restaurants"][0]
    body = {"restaurant_id": rest["id"], "items": [{"name": "Idli", "qty": 1, "price": 30}]}
    h = auth(cus["token"]) | {"Idempotency-Key": "k-123"}
    with ThreadPoolExecutor(8) as ex:
        rs = list(ex.map(lambda _: httpx.post(api.base_url.join("/api/orders"), headers=h, json=body, timeout=30), range(8)))
    assert {r.status_code for r in rs} == {201}
    assert len({r.json()["id"] for r in rs}) == 1
    body2 = {**body, "items": [{"name": "Idli", "qty": 2, "price": 30}]}
    assert api.post("/api/orders", headers=h, json=body2).status_code == 409
    assert len(api.get("/api/orders", headers=auth(cus["token"])).json()["orders"]) == 1


# ---------------- M6 payments
def test_webhook_security(api, world):
    w = world()
    cus, rest = w["customers"][0], w["restaurants"][0]
    o = api.post("/api/orders", headers=auth(cus["token"]), json={"restaurant_id": rest["id"], "items": [{"name": "x", "qty": 1, "price": 10}]}).json()
    raw, hd = signed(o["id"], o["total"], secret="wrong")
    assert api.post("/api/payments/webhook", content=raw, headers=hd).status_code == 401              # forged
    raw, hd = signed(o["id"], o["total"], ts=int(time.time()) - 3600)
    assert api.post("/api/payments/webhook", content=raw, headers=hd).status_code == 401              # stale replay
    raw, hd = signed(o["id"], o["total"])
    assert api.post("/api/payments/webhook", content=raw + b" ", headers=hd).status_code == 401       # tampered body
    assert api.post("/api/payments/webhook", content=raw).status_code == 401                          # unsigned
    raw, hd = signed(o["id"], 1.0)
    assert api.post("/api/payments/webhook", content=raw, headers=hd).status_code == 422              # wrong amount
    assert api.get(f"/api/orders/{o['id']}", headers=auth(cus["token"])).json()["payment_status"] == "PENDING"
    raw, hd = signed(o["id"], o["total"], eid="evt_fixed_1")
    assert api.post("/api/payments/webhook", content=raw, headers=hd).json()["payment_status"] == "PAID"
    r = api.post("/api/payments/webhook", content=raw, headers=hd)                                    # exact replay
    assert r.status_code == 200 and r.json()["duplicate"] is True
    ev = api.get(f"/api/orders/{o['id']}", headers=auth(cus["token"])).json()["timeline"]
    assert [e["type"] for e in ev].count("payment_succeeded") == 1


# ---------------- M3 / M4 dispatch
def test_nearest_rider_gets_offer_and_accept(api, world):
    w = world(riders=3)
    oid = place_paid(api, w)
    res = api.get(f"/api/orders/{oid}", headers=auth(w["customers"][0]["token"])).json()["pickup"]
    for r in w["riders"]:   # ping everyone; rider 1 right at the restaurant
        pos = res if r is w["riders"][1] else {"lat": res["lat"] + 0.01, "lng": res["lng"] + 0.01}
        assert api.post(f"/api/riders/{r['id']}/location", headers=auth(r["token"]), json=pos).status_code == 200
    make_ready(api, w, oid)
    off = poll_offer(api, w["riders"][1], oid)
    assert off, "nearest rider should be offered"
    for other in (0, 2):
        assert api.get(f"/api/riders/{w['riders'][other]['id']}/offers", headers=auth(w["riders"][other]["token"])).json()["offers"] == []
    r = api.post(f"/api/riders/{w['riders'][1]['id']}/offers/{off['offer_id']}/accept", headers=auth(w["riders"][1]["token"]))
    assert r.status_code == 200
    assert api.get(f"/api/orders/{oid}", headers=auth(w["customers"][0]["token"])).json()["rider_id"] == w["riders"][1]["id"]


def test_late_accept_is_rejected_and_next_rider_gets_it(api, world):
    w = world(riders=2)
    oid = place_paid(api, w)
    pos = api.get(f"/api/orders/{oid}", headers=auth(w["customers"][0]["token"])).json()["pickup"]
    a, b = w["riders"]
    api.post(f"/api/riders/{a['id']}/location", headers=auth(a["token"]), json=pos)
    api.post(f"/api/riders/{b['id']}/location", headers=auth(b["token"]), json={"lat": pos["lat"] + 0.005, "lng": pos["lng"]})
    make_ready(api, w, oid)
    first = poll_offer(api, a, oid)
    assert first
    time.sleep(3.3)                                   # OFFER_TTL_SECONDS=3 in tests
    r = api.post(f"/api/riders/{a['id']}/offers/{first['offer_id']}/accept", headers=auth(a["token"]))
    assert r.status_code == 410 and r.json()["error"]["code"] == "OFFER_EXPIRED"
    # keep b alive and expect the order to move on to b (a is excluded as already tried)
    api.post(f"/api/riders/{b['id']}/location", headers=auth(b["token"]), json={"lat": pos["lat"] + 0.005, "lng": pos["lng"]})
    second = poll_offer(api, b, oid)
    assert second
    assert api.post(f"/api/riders/{b['id']}/offers/{second['offer_id']}/accept", headers=auth(b["token"])).status_code == 200


def test_out_of_radius_rider_not_offered(api, world):
    w = world(riders=1)
    oid = place_paid(api, w)            # rider seeded online at creation, never pinged again
    pos = api.get(f"/api/orders/{oid}", headers=auth(w["customers"][0]["token"])).json()["pickup"]
    far = {"lat": pos["lat"] + 1.0, "lng": pos["lng"]}   # ~111 km away: outside any radius
    r = w["riders"][0]
    api.post(f"/api/riders/{r['id']}/location", headers=auth(r["token"]), json=far)
    make_ready(api, w, oid)
    time.sleep(2)
    assert api.get(f"/api/riders/{r['id']}/offers", headers=auth(r["token"])).json()["offers"] == []


def test_dispatch_race_no_double_assignment_and_capacity(api, world):
    N_ORD, N_RID, CAP = 30, 10, 2
    w = world(riders=N_RID, restaurants=3, customers=5, cap=CAP)
    oids = []
    for i in range(N_ORD):
        oids.append(place_paid(api, w, ci=i % 5, ri=i % 3))
    for r in w["riders"]:
        api.post(f"/api/riders/{r['id']}/location", headers=auth(r["token"]), json=w["near"])
    stop = threading.Event()
    accepted, lock = [], threading.Lock()

    def rider_loop(r):
        with httpx.Client(base_url=str(api.base_url), timeout=30) as c:
            while not stop.is_set():
                c.post(f"/api/riders/{r['id']}/location", headers=auth(r["token"]), json=w["near"])
                for off in c.get(f"/api/riders/{r['id']}/offers", headers=auth(r["token"])).json()["offers"]:
                    # every rider also hammers accept twice in parallel to provoke races
                    with ThreadPoolExecutor(2) as ex:
                        rs = list(ex.map(lambda _: c.post(f"/api/riders/{r['id']}/offers/{off['offer_id']}/accept", headers=auth(r["token"])), range(2)))
                    if any(x.status_code == 200 for x in rs):
                        with lock:
                            accepted.append((r["id"], off["order_id"]))
                time.sleep(0.1)

    ths = [threading.Thread(target=rider_loop, args=(r,)) for r in w["riders"]]
    [t.start() for t in ths]
    with ThreadPoolExecutor(10) as ex:       # READY all orders concurrently
        list(ex.map(lambda i: make_ready(api, w, oids[i], ri=i % 3), range(N_ORD)))
    end = time.time() + 30
    while time.time() < end and len({o for _, o in accepted}) < N_RID * CAP:
        time.sleep(0.3)
    stop.set(); [t.join() for t in ths]
    assert len({o for _, o in accepted}) == N_RID * CAP         # exactly capacity worth of orders assigned, rest waiting
    per_order = {}
    for rid, oid in accepted:
        per_order.setdefault(oid, set()).add(rid)
    assert all(len(v) == 1 for v in per_order.values()), "an order went to two riders"
    adm = api.post("/api/auth/login", json={"id": "admin", "password": "adminpw"}).json()["token"]
    inv = api.get("/api/admin/invariants", headers=auth(adm)).json()
    assert inv["ok"], inv


# ---------------- M5 tracking
def test_sse_tracking(api, world, base):
    w = world(riders=1)
    oid = place_paid(api, w)
    r, cus = w["riders"][0], w["customers"][0]
    pos = api.get(f"/api/orders/{oid}", headers=auth(cus["token"])).json()["pickup"]
    api.post(f"/api/riders/{r['id']}/location", headers=auth(r["token"]), json=pos)
    events = []

    def listen():
        with httpx.stream("GET", f"{base}/api/orders/{oid}/track?token={cus['token']}", timeout=30) as s:
            ev = None
            for line in s.iter_lines():
                if line.startswith("event:"):
                    ev = line[6:].strip()
                elif line.startswith("data:"):
                    events.append((ev, json.loads(line[5:])))
                    if ev == "status" and events[-1][1]["status"] == "DELIVERED":
                        return
    t = threading.Thread(target=listen); t.start(); time.sleep(0.5)
    make_ready(api, w, oid)
    off = poll_offer(api, r, oid)
    api.post(f"/api/riders/{r['id']}/offers/{off['offer_id']}/accept", headers=auth(r["token"]))
    api.post(f"/api/riders/{r['id']}/location", headers=auth(r["token"]), json={"lat": pos["lat"] + 0.004, "lng": pos["lng"]})
    api.post(f"/api/orders/{oid}/status", headers=auth(r["token"]), json={"status": "PICKED_UP"})
    api.post(f"/api/riders/{r['id']}/location", headers=auth(r["token"]), json={"lat": pos["lat"] + 0.002, "lng": pos["lng"]})
    api.post(f"/api/orders/{oid}/status", headers=auth(r["token"]), json={"status": "DELIVERED"})
    t.join(10)
    kinds = [e for e, _ in events]
    assert kinds[0] == "snapshot" and "location" in kinds and kinds.count("status") >= 3
    locs = [d for e, d in events if e == "location"]
    assert all(isinstance(d["eta_seconds"], int) for d in locs)
    # stranger cannot subscribe
    other = world(customers=1)["customers"][0]
    assert api.get(f"/api/orders/{oid}/track", headers=auth(other["token"])).status_code == 403


# ---------------- M7 support
def test_support_grounded(api, world):
    w = world(riders=0)
    cus = w["customers"][0]
    r = api.post("/api/support/ask", headers=auth(cus["token"]), json={"question": "where is my order?"})
    assert r.status_code == 200 and "no orders" in r.json()["answer"].lower()      # nothing to invent
    oid = place_paid(api, w)
    a = api.post("/api/support/ask", headers=auth(cus["token"]), json={"question": "Where is my order?"}).json()
    assert a["order_id"] == oid and "accepted" in a["answer"].lower()
    assert a["grounding"]["tool_calls"][0]["result"]["status"] == "ACCEPTED"
    d = api.post("/api/support/ask", headers=auth(cus["token"]), json={"question": "why is it late?", "order_id": oid}).json()
    assert d["grounding"]["tool_calls"][-1]["name"] == "analyze_delay"
    assert "late" not in d["answer"].lower().split("because")[0] or d["delay_reason"]
    bad = api.post("/api/support/ask", headers=auth(cus["token"]), json={"question": "status?", "order_id": "ord_doesnotexist1"}).json()
    assert "can't tell you" in bad["answer"] and bad["order_id"] is None


def test_silent_rider_goes_offline(api, world):
    """OFFLINE_AFTER_SECONDS=8 in the test server (60 in production)."""
    w = world(riders=1)
    r, cus = w["riders"][0], w["customers"][0]
    oid = place_paid(api, w)
    pos = api.get(f"/api/orders/{oid}", headers=auth(cus["token"])).json()["pickup"]
    assert api.post(f"/api/riders/{r['id']}/location", headers=auth(r["token"]), json=pos).status_code == 200
    assert api.get(f"/api/riders/{r['id']}", headers=auth(r["token"])).json()["online"] is True
    time.sleep(9)
    assert api.get(f"/api/riders/{r['id']}", headers=auth(r["token"])).json()["online"] is False
    make_ready(api, w, oid)
    time.sleep(2)
    assert api.get(f"/api/riders/{r['id']}/offers", headers=auth(r["token"])).json()["offers"] == []
    api.post(f"/api/riders/{r['id']}/location", headers=auth(r["token"]), json=pos)   # comes back online
    assert poll_offer(api, r, oid), "order should be offered once the rider is back"
