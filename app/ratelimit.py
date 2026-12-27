"""Sliding-window rate limiter (pure ASGI, so it does not buffer SSE streams).
Keyed by bearer token, else client IP. Webhook, docs and health are exempt."""
import json
import time
from collections import defaultdict, deque

from . import config as cfg

EXEMPT = ("/api/payments/webhook", "/docs", "/openapi.json", "/redoc", "/api/health", "/api/eval/")


class RateLimitMiddleware:
    def __init__(self, app):
        self.app = app
        self.hits: dict[str, deque] = defaultdict(deque)
        self.last_gc = time.time()

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or cfg.RATE_LIMIT_PER_MIN <= 0 or scope["path"].startswith(EXEMPT):
            return await self.app(scope, receive, send)
        headers = dict(scope["headers"])
        key = headers.get(b"authorization", b"").decode()[-48:] or (scope.get("client") or ("anon",))[0]
        now = time.time()
        dq = self.hits[key]
        while dq and dq[0] <= now - 60:
            dq.popleft()
        if len(dq) >= cfg.RATE_LIMIT_PER_MIN:
            retry = max(1, int(60 - (now - dq[0])))
            body = json.dumps({"error": {"code": "RATE_LIMITED", "message": "Too many requests",
                                         "details": {"retry_after_seconds": retry}}}).encode()
            await send({"type": "http.response.start", "status": 429, "headers": [
                (b"content-type", b"application/json"), (b"retry-after", str(retry).encode())]})
            return await send({"type": "http.response.body", "body": body})
        dq.append(now)
        if now - self.last_gc > 120:
            self.last_gc = now
            for k in [k for k, v in self.hits.items() if not v or v[-1] < now - 60]:
                self.hits.pop(k, None)
        await self.app(scope, receive, send)
