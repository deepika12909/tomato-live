"""Central configuration. Everything is overridable through environment variables."""
import os


def _f(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _b(name: str, default: str = "0") -> bool:
    return os.environ.get(name, default).lower() in ("1", "true", "yes", "on")


DB_PATH = os.environ.get("DB_PATH", os.path.join(os.path.dirname(__file__), "..", "data", "tomato.db"))
JWT_SECRET = os.environ.get("JWT_SECRET", "dev-secret-change-me-use-a-long-random-value")
JWT_TTL_SECONDS = int(_f("JWT_TTL_SECONDS", 7 * 24 * 3600))
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "admin-change-me")

# Payments (mock provider)
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
WEBHOOK_TOLERANCE_SECONDS = int(_f("WEBHOOK_TOLERANCE_SECONDS", 300))

# Test hooks (POST /api/eval/actors). Off unless the flag is set.
EVAL_ENABLED = _b("EVAL_ENABLED", "0")

# Dispatch
OFFER_TTL_SECONDS = _f("OFFER_TTL_SECONDS", 30)
OFFLINE_AFTER_SECONDS = _f("OFFLINE_AFTER_SECONDS", 60)
DISPATCH_RADIUS_M = _f("DISPATCH_RADIUS_M", 5000)
DISPATCH_RADIUS_STEP_M = _f("DISPATCH_RADIUS_STEP_M", 1000)
DISPATCH_MAX_RADIUS_M = _f("DISPATCH_MAX_RADIUS_M", 10000)
DISPATCH_RETRY_SECONDS = _f("DISPATCH_RETRY_SECONDS", 2)
DISPATCH_BATCH = int(_f("DISPATCH_BATCH", 16))
DISPATCH_CANDIDATES = int(_f("DISPATCH_CANDIDATES", 15))
JOB_LEASE_SECONDS = _f("JOB_LEASE_SECONDS", 15)
LOCATION_FLUSH_SECONDS = _f("LOCATION_FLUSH_SECONDS", 1.0)

# Support / delay analysis
PROMISE_SECONDS = _f("PROMISE_SECONDS", 45 * 60)
PREP_THRESHOLD_S = _f("PREP_THRESHOLD_S", 20 * 60)
DISPATCH_THRESHOLD_S = _f("DISPATCH_THRESHOLD_S", 3 * 60)
PICKUP_THRESHOLD_S = _f("PICKUP_THRESHOLD_S", 10 * 60)
TRANSIT_THRESHOLD_S = _f("TRANSIT_THRESHOLD_S", 25 * 60)
ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
SUPPORT_MODEL = os.environ.get("SUPPORT_MODEL", "claude-haiku-5-5")

# Rate limiting (requests per principal per minute). 0 disables.
RATE_LIMIT_PER_MIN = int(_f("RATE_LIMIT_PER_MIN", 1200))
