"""Starts a real uvicorn process (so SSE, threads and the worker behave as in production)."""
import json, os, socket, subprocess, sys, tempfile, time

import httpx
import pytest

SECRET = "whsec_aiopen_r2_test"
ROOT = os.path.dirname(os.path.dirname(__file__))


@pytest.fixture(scope="session")
def base():
    s = socket.socket(); s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]; s.close()
    d = tempfile.mkdtemp()
    env = {**os.environ, "DB_PATH": f"{d}/t.db", "EVAL_ENABLED": "1", "OFFER_TTL_SECONDS": "3", "WEBHOOK_SECRET": SECRET,
           "ADMIN_PASSWORD": "adminpw", "RATE_LIMIT_PER_MIN": "0", "DISPATCH_RETRY_SECONDS": "0.5", "OFFLINE_AFTER_SECONDS": "8", "PYTHONPATH": ROOT}
    p = subprocess.Popen([sys.executable, "-m", "uvicorn", "app.main:app", "--port", str(port), "--log-level", "warning"],
                         cwd=ROOT, env=env)
    url = f"http://127.0.0.1:{port}"
    for _ in range(100):
        try:
            if httpx.get(url + "/api/health").status_code == 200:
                break
        except Exception:
            time.sleep(0.1)
    yield url
    p.terminate(); p.wait(5)


@pytest.fixture()
def api(base):
    with httpx.Client(base_url=base, timeout=30) as c:
        yield c


def auth(tok):
    return {"Authorization": f"Bearer {tok}"}


def signed(order_id, amount, eid=None, ts=None, secret=SECRET):
    import hashlib, hmac
    raw = json.dumps({"id": eid or f"evt_{os.urandom(6).hex()}", "type": "payment.succeeded",
                      "data": {"order_id": order_id, "amount": amount}}).encode()
    ts = ts or int(time.time())
    sig = hmac.new(secret.encode(), f"{ts}.".encode() + raw, hashlib.sha256).hexdigest()
    return raw, {"X-Signature": f"t={ts},v1={sig}", "Content-Type": "application/json"}


_area = iter(range(1, 10_000))


@pytest.fixture()
def world(api):
    """Every world gets its own patch of map (~55 km apart) so READY orders left over from
    other tests can never compete for these riders."""
    def make(riders=2, restaurants=1, customers=1, cap=2):
        near = {"lat": 10.0 + next(_area) * 0.5, "lng": 77.5946}
        r = api.post("/api/eval/actors", json={"riders": riders, "restaurants": restaurants, "customers": customers,
                                                "near": near, "rider_capacity": cap})
        assert r.status_code == 200, r.text
        return {**r.json(), "near": near}
    return make


def place_paid(api, w, ci=0, ri=0, key=None):
    cus, res = w["customers"][ci], w["restaurants"][ri]
    h = auth(cus["token"]) | ({"Idempotency-Key": key} if key else {})
    o = api.post("/api/orders", headers=h, json={"restaurant_id": res["id"], "items": [{"name": "Dosa", "qty": 2, "price": 55.5}]})
    assert o.status_code == 201, o.text
    oid, total = o.json()["id"], o.json()["total"]
    raw, hd = signed(oid, total)
    assert api.post("/api/payments/webhook", content=raw, headers=hd).status_code == 200
    return oid


def make_ready(api, w, oid, ri=0):
    r = api.post(f"/api/orders/{oid}/status", headers=auth(w["restaurants"][ri]["token"]), json={"status": "READY"})
    assert r.status_code == 200, r.text
