"""AI support. Answers come only from tool results (real order data).

Two modes share the same tools:
  * llm   - if ANTHROPIC_API_KEY is set, Claude drives the tool loop (Messages API tool use)
  * rules - otherwise (or on any LLM error) a deterministic intent router calls the same tools
            and fills answer templates from their output.
Either way the response carries `grounding.tool_calls` so every claim is traceable.
Delay reasons are classified by rules from order timestamps (not by the LLM), so ops numbers are stable.
"""
import json
import logging
import re
import time

import httpx
from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, Field

from . import config as cfg
from .auth import Principal, get_principal, require
from .db import conn
from .errors import AppError
from .live import rider_point
from .orders import iso, order_json

log = logging.getLogger("tomato.support")
router = APIRouter(prefix="/api", tags=["support"])


# ------------------------------------------------------------------ delay classification
def _events(order_id: str) -> dict:
    ev: dict = {"offer_expired": 0, "offers": 0}
    for e in conn().execute("SELECT type, ts FROM order_events WHERE order_id=? ORDER BY id", (order_id,)):
        if e["type"] == "offer_expired":
            ev["offer_expired"] += 1
        elif e["type"] == "offer_made":
            ev["offers"] += 1
        else:
            ev.setdefault(e["type"], e["ts"])
    return ev


def classify_delay(order_id: str) -> dict:
    o = conn().execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
    if not o:
        raise AppError(404, "ORDER_NOT_FOUND", "Order not found")
    ev, now = _events(order_id), time.time()
    end = ev.get("delivered") or ev.get("cancelled") or now
    promised = o["created_at"] + cfg.PROMISE_SECONDS
    stages = []   # (reason, seconds spent, threshold)
    if o["status"] == "CANCELLED":
        return {"order_id": order_id, "late": False, "reason": "CANCELLED", "primary_reason": "CANCELLED",
                "evidence": ["Order was cancelled."], "promised_at": iso(promised)}
    if o["payment_status"] != "PAID":
        stages.append(("PAYMENT_PENDING", end - o["created_at"], 120))
    else:
        acc = ev.get("accepted", o["created_at"])
        stages.append(("RESTAURANT_PREP_DELAY", ev.get("ready", end) - acc, cfg.PREP_THRESHOLD_S))
        if "ready" in ev:
            reason = "RIDER_NOT_ACCEPTING" if ev["offer_expired"] else "NO_RIDER_AVAILABLE"
            stages.append((reason, ev.get("assigned", end) - ev["ready"], cfg.DISPATCH_THRESHOLD_S))
        if "assigned" in ev:
            stages.append(("RIDER_PICKUP_DELAY", ev.get("picked_up", end) - ev["assigned"], cfg.PICKUP_THRESHOLD_S))
        if "picked_up" in ev:
            stages.append(("TRANSIT_DELAY", end - ev["picked_up"], cfg.TRANSIT_THRESHOLD_S))
    over = [(r, s, t) for r, s, t in stages if s > t]
    rider_silent = bool(o["rider_id"]) and o["status"] in ("READY", "PICKED_UP") and rider_point(o["rider_id"]) is None
    if rider_silent:
        over.append(("RIDER_OFFLINE", 0, 0))
    is_late = end > promised
    primary = max(over, key=lambda x: (x[0] == "RIDER_OFFLINE", x[1] / x[2] if x[2] else 0))[0] if over else None
    if not primary and is_late:
        primary = "UNATTRIBUTED"
    return {
        "order_id": order_id, "late": bool(is_late or over), "past_promised_time": is_late,
        "primary_reason": primary, "reason": primary or "ON_TIME",
        "evidence": [f"{r}: {int(s)}s spent (threshold {int(t)}s)" if r != "RIDER_OFFLINE" else
                     "Assigned rider has not sent a location ping in over 60s" for r, s, t in over],
        "stage_seconds": {r: int(s) for r, s, _ in stages}, "promised_at": iso(promised),
    }


# ------------------------------------------------------------------ tools
def _visible(order_id: str | None, p: Principal):
    if not order_id:
        return None
    o = conn().execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
    if not o or not (p.role == "admin" or (p.role == "customer" and o["customer_id"] == p.id)):
        return None
    return o


def tool_get_order(p: Principal, order_id: str | None = None) -> dict:
    """Look up an order; with no order_id returns the customer's most recent order."""
    o = _visible(order_id, p)
    if order_id and not o:
        return {"found": False, "message": f"No order {order_id} found for this account"}
    if not o:
        o = conn().execute("SELECT * FROM orders WHERE customer_id=? ORDER BY created_at DESC LIMIT 1", (p.id,)).fetchone()
        if not o:
            return {"found": False, "message": "This account has no orders"}
    j = order_json(o)
    return {"found": True, "order_id": j["id"], "status": j["status"], "payment_status": j["payment_status"],
            "total": j["total"], "rider_assigned": bool(j["rider_id"]), "rider_location": j["rider_location"],
            "eta_seconds": j["eta_seconds"], "created_at": j["created_at"], "updated_at": j["updated_at"]}


def tool_analyze_delay(p: Principal, order_id: str | None = None) -> dict:
    o = _visible(order_id, p)
    if not o:
        return {"found": False, "message": "Order not found for this account"}
    return {"found": True, **classify_delay(o["id"])}


TOOLS = {"get_order": tool_get_order, "analyze_delay": tool_analyze_delay}
TOOL_SPECS = [
    {"name": "get_order", "description": "Get real status, ETA and rider info for an order. Omit order_id for the latest order.",
     "input_schema": {"type": "object", "properties": {"order_id": {"type": "string"}}}},
    {"name": "analyze_delay", "description": "Classify why an order is late using its real timestamps.",
     "input_schema": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
]


def _call(p: Principal, trace: list, name: str, args: dict) -> dict:
    try:
        res = TOOLS[name](p, **{k: v for k, v in args.items() if k == "order_id"})
    except Exception as e:  # tool errors are data for the model, not crashes
        res = {"error": str(e)}
    trace.append({"name": name, "args": args, "result": res})
    return res


# ------------------------------------------------------------------ answering
def _mins(s):
    return "under a minute" if s is None or s < 60 else f"about {round(s / 60)} min"


STATUS_TEXT = {
    "PLACED": "has been placed and is waiting for payment confirmation",
    "ACCEPTED": "is paid and accepted; the restaurant is preparing it",
    "READY": "is ready at the restaurant",
    "PICKED_UP": "has been picked up and is on its way to you",
    "DELIVERED": "was delivered",
    "CANCELLED": "was cancelled",
}
REASON_TEXT = {
    "PAYMENT_PENDING": "payment has not been confirmed yet",
    "RESTAURANT_PREP_DELAY": "the restaurant is taking longer than usual to prepare it",
    "NO_RIDER_AVAILABLE": "no rider has been available nearby to pick it up",
    "RIDER_NOT_ACCEPTING": "nearby riders did not accept the delivery offer in time",
    "RIDER_PICKUP_DELAY": "the rider is taking longer than expected to reach the restaurant",
    "TRANSIT_DELAY": "the delivery is taking longer than expected on the road",
    "RIDER_OFFLINE": "we have lost contact with the rider's location",
    "UNATTRIBUTED": "the order passed its promised time without a single clear cause in our data",
}


def rules_answer(p: Principal, question: str, order_id: str | None, trace: list) -> tuple[str, str]:
    q = question.lower()
    m = re.search(r"\bord_[0-9a-f]{8,}\b", question)
    order_id = order_id or (m.group(0) if m else None)
    intent = "delay" if re.search(r"\b(late|delay|delayed|slow|why|taking so long|still)\b", q) else "where"
    o = _call(p, trace, "get_order", {"order_id": order_id} if order_id else {})
    if not o.get("found"):
        return intent, o["message"] + ". I can't tell you anything about an order I can't find."
    oid, st = o["order_id"], o["status"]
    base = f"Order {oid} {STATUS_TEXT[st]}."
    eta = o.get("eta_seconds")
    if intent == "where":
        extra = ""
        if st in ("PICKED_UP", "READY") and o["rider_assigned"]:
            extra = " A rider is assigned" + (" and their live location is on the tracking screen." if o["rider_location"] else
                                              ", but we have no recent location from them.")
        elif st == "READY":
            extra = " We are still looking for a rider."
        if eta is not None:
            extra += f" Estimated arrival: {_mins(eta)}."
        return intent, base + extra
    d = _call(p, trace, "analyze_delay", {"order_id": oid})
    if st in ("DELIVERED", "CANCELLED") or not d.get("late"):
        tail = f" Estimated arrival: {_mins(eta)}." if eta is not None else ""
        return intent, base + " I don't see a delay on this order." + tail
    why = REASON_TEXT.get(d["primary_reason"], "the cause is not clear from our data")
    txt = f"{base} It is running late because {why}."
    if d.get("evidence"):
        txt += " Details: " + "; ".join(d["evidence"]) + "."
    if eta is not None:
        txt += f" Current estimated arrival: {_mins(eta)}."
    return intent, txt


def llm_answer(p: Principal, question: str, order_id: str | None, trace: list) -> str:
    system = ("You are Tomato's delivery support assistant. Answer ONLY using tool results. Never guess a status, ETA or "
              "reason. If a tool finds no order, say so. Keep answers under 80 words. "
              + (f"The customer is asking about order {order_id}." if order_id else ""))
    msgs = [{"role": "user", "content": question}]
    for _ in range(5):
        r = httpx.post("https://api.anthropic.com/v1/messages", timeout=20,
                       headers={"x-api-key": cfg.ANTHROPIC_API_KEY, "anthropic-version": "2023-06-01"},
                       json={"model": cfg.SUPPORT_MODEL, "max_tokens": 400, "system": system, "tools": TOOL_SPECS, "messages": msgs})
        r.raise_for_status()
        out = r.json()
        msgs.append({"role": "assistant", "content": out["content"]})
        uses = [b for b in out["content"] if b["type"] == "tool_use"]
        if not uses:
            return "".join(b["text"] for b in out["content"] if b["type"] == "text").strip()
        msgs.append({"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": u["id"], "content": json.dumps(_call(p, trace, u["name"], u["input"]))}
            for u in uses]})
    raise RuntimeError("tool loop did not finish")


class AskIn(BaseModel):
    question: str = Field(min_length=1, max_length=500)
    order_id: str | None = None


@router.post("/support/ask", summary="Ask support: 'where is my order?' / 'why is it late?'")
def ask(body: AskIn, p: Principal = Depends(require("customer", "admin"))):
    trace: list = []
    mode, answer, intent = "rules", None, None
    if cfg.ANTHROPIC_API_KEY:
        try:
            answer, mode = llm_answer(p, body.question, body.order_id, trace), "llm"
            if not trace:                      # model answered without looking anything up: not allowed
                raise RuntimeError("no tool call")
        except Exception as e:
            log.warning("llm support failed, using rules: %r", e)
            trace.clear()
            answer = None
    if answer is None:
        intent, answer = rules_answer(p, body.question, body.order_id, trace)
        mode = "rules"
    delay = next((t["result"] for t in trace if t["name"] == "analyze_delay" and t["result"].get("found")), None)
    oid = next((t["result"].get("order_id") for t in trace if t["result"].get("found")), None)
    return {"answer": answer, "order_id": oid, "mode": mode, "intent": intent,
            "delay_reason": delay["primary_reason"] if delay else None,
            "grounding": {"tool_calls": trace}}


@router.get("/admin/delays", tags=["admin"], summary="Ops: delay reasons across active and recent orders")
def delays(p: Principal = Depends(require("admin")), hours: int = Query(24, ge=1, le=168)):
    rows = conn().execute("SELECT id FROM orders WHERE status NOT IN ('CANCELLED') AND created_at>? ORDER BY created_at DESC LIMIT 1000",
                          (time.time() - hours * 3600,)).fetchall()
    counts: dict[str, int] = {}
    late = []
    for r in rows:
        d = classify_delay(r["id"])
        if d["late"]:
            counts[d["primary_reason"]] = counts.get(d["primary_reason"], 0) + 1
            late.append({"order_id": d["order_id"], "reason": d["primary_reason"], "evidence": d["evidence"]})
    return {"orders_checked": len(rows), "late_orders": len(late), "by_reason": counts, "late": late[:100]}
