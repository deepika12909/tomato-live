# Tomato Live: order dispatch and live tracking backend

FastAPI + SQLite (WAL). One deployable, clear modules. Interactive API docs at **`/docs`** (OpenAPI at `/openapi.json`).

```bash
pip install -r requirements.txt
EVAL_ENABLED=1 ADMIN_PASSWORD=change-me uvicorn app.main:app --port 8000 --workers 1
pytest -q tests                                   # 12 integration tests, real server process
python scripts/simulate.py --base http://localhost:8000 --admin-password change-me   # 200 orders / 100 riders
```
Docker: `docker build -t tomato . && docker run -p 8000:8000 -e ADMIN_PASSWORD=change-me tomato` (`render.yaml` included).
**Run exactly one worker process** (the geo index and SSE hub are in-memory; see ARCHITECTURE.md).

## Environment
| Var | Default | Purpose |
|---|---|---|
| `EVAL_ENABLED` | `0` (`1` in Dockerfile) | enables `POST /api/eval/actors` |
| `WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC secret for the payment webhook |
| `JWT_SECRET`, `ADMIN_PASSWORD` | dev values | **set both in production**; admin login id is `admin` |
| `OFFER_TTL_SECONDS` | `30` | offer accept window |
| `OFFLINE_AFTER_SECONDS` | `60` | silent rider => offline |
| `DISPATCH_RADIUS_M` | `5000` | search radius (widens +1 km per failed attempt, max 10 km) |
| `RATE_LIMIT_PER_MIN` | `1200` | per token/IP, `0` disables (bonus: rate limiting) |
| `ANTHROPIC_API_KEY`, `SUPPORT_MODEL` | unset | optional LLM-driven support (see below) |

## API contract
All errors: `{"error": {"code", "message", "details?"}}`. Auth: `Authorization: Bearer <jwt>` (roles `customer | restaurant | rider | admin`).

| Endpoint | Who | Notes |
|---|---|---|
| `POST /api/auth/register`, `/login` | anyone | admin is seeded (`admin` / `ADMIN_PASSWORD`) |
| `POST /api/orders` | customer | body `{restaurant_id, items:[{name,qty,price}], delivery:{lat,lng}}`. `Idempotency-Key` header optional but recommended: same key + same body returns the same order (201, `Idempotent-Replay: true`); same key + different body is `409`. Delivery defaults to the customer's saved location. Missing item price defaults to 10.00 (no menu service). |
| `POST /api/orders/:id/status` | restaurant / rider / customer / admin | `{status, reason?}`. See state machine below |
| `GET /api/orders/:id`, `GET /api/orders` | participants | includes `eta_seconds`, `rider_location`, `timeline` |
| `GET /api/orders/:id/track` | participants | **SSE** (below) |
| `POST /api/riders/:id/location` | rider | `{lat,lng}` every ~5 s |
| `GET /api/riders/:id/offers` | rider | `{"offers":[{offer_id, order_id, expires_in_seconds, pickup, delivery}]}` |
| `POST /api/riders/:id/offers/:offerId/accept` / `decline` | rider | late accept returns `410 OFFER_EXPIRED` |
| `POST /api/payments/webhook` | provider | signed, idempotent |
| `POST /api/payments/mock/charge/:orderId` | customer | mock provider: signs and delivers a webhook for you |
| `POST /api/support/ask` | customer/admin | `{question, order_id?}` |
| `GET /api/admin/delays`, `/api/admin/invariants` | admin | ops delay report; double-assignment/capacity check straight from the DB |
| `POST /api/eval/actors` | test hook | needs `EVAL_ENABLED=1` |

### State machine
`PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED`; `CANCELLED` from `PLACED/ACCEPTED/READY`.
Anything else is `409 ILLEGAL_TRANSITION`. Who: restaurant sets `ACCEPTED`/`READY`; assigned rider sets `PICKED_UP`/`DELIVERED`;
customer may cancel until `ACCEPTED`; restaurant until `READY`; admin overrides. Wrong role is `403`.
**Payment gating:** a successful payment webhook marks the order `PAID` and moves it `PLACED -> ACCEPTED` automatically; a restaurant `ACCEPTED` call on an unpaid order is `402 PAYMENT_REQUIRED`, and on an already-accepted order a no-op `200`. Cancelling a paid order sets `payment_status=REFUNDED` (mock).

### Realtime: SSE `GET /api/orders/:id/track`
Auth via bearer header or `?token=<jwt>` (browsers' `EventSource` cannot set headers). Events:
`snapshot` (first), `status` (`status`, `eta_seconds`, rider info, `event:"rider_assigned"` on assignment), `location` (`lat,lng,ts,status,eta_seconds`, one per rider ping).
Stream closes after `DELIVERED`/`CANCELLED`; `: keep-alive` comment every 15 s.
ETA = live distance (haversine x1.3 road factor at ~20 km/h) rider->restaurant + 2 min handover + restaurant->customer while `READY`; rider->customer once `PICKED_UP`. Recomputed on every ping.

### Payments webhook
`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. Constant-time compare; `|now - t| > 300 s` => `401 STALE_SIGNATURE` (replay window); bad/missing => `401`.
Event `id` is a primary key: redelivery returns `200 {"duplicate": true}` and changes nothing. Amount must equal the order total (`422 AMOUNT_MISMATCH`). `payment.failed` is recorded.

### AI support (`POST /api/support/ask`)
Answers "where is my order?" / "why is it late?" from **tool calls** (`get_order`, `analyze_delay`) against real data; the response includes `grounding.tool_calls` with every tool result used. No order => it says so rather than guessing. Delay reasons (`RESTAURANT_PREP_DELAY`, `NO_RIDER_AVAILABLE`, `RIDER_NOT_ACCEPTING`, `RIDER_PICKUP_DELAY`, `TRANSIT_DELAY`, `RIDER_OFFLINE`, `PAYMENT_PENDING`) are classified from event timestamps; `GET /api/admin/delays` aggregates them for ops.
Without `ANTHROPIC_API_KEY` the same tools are driven by a deterministic intent router (`mode: "rules"`). With a key, Claude drives the tool loop (`mode: "llm"`), and any LLM failure or an answer without a tool call falls back to the rules path. The LLM path is not covered by the automated tests (needs a live key).

## Bonus implemented
Rate limiting (sliding window, `429` + `Retry-After`). Not implemented: order batching, surge-aware assignment.

## Tests
`tests/test_api.py` starts a real uvicorn process and covers auth/validation, state machine, idempotency under 8 parallel requests, webhook forgery/replay/tamper/amount, nearest-rider offers, late accept (`410`) and re-offer, out-of-radius rider, silent rider going offline and coming back, a dispatch race (30 orders, 10 riders, capacity 2, concurrent double accepts, then DB invariant check), SSE end to end, and grounded support.
