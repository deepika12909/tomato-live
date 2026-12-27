"""JWT (HS256) auth with four roles. Tokens go in `Authorization: Bearer`, or `?token=`
for SSE clients (EventSource cannot set headers)."""
import hashlib
import hmac
import os
import time
from dataclasses import dataclass

import jwt
from fastapi import APIRouter, Depends, Request
from fastapi.security import HTTPBearer
from pydantic import BaseModel, Field

from . import config as cfg
from .db import conn, new_id, tx
from .errors import AppError

ROLES = ("customer", "restaurant", "rider", "admin")
_bearer = HTTPBearer(auto_error=False, description="JWT from /api/auth/login or /api/auth/register")


@dataclass
class Principal:
    id: str
    role: str


def issue_token(user_id: str, role: str, ttl: int | None = None) -> str:
    now = int(time.time())
    return jwt.encode({"sub": user_id, "role": role, "iat": now, "exp": now + (ttl or cfg.JWT_TTL_SECONDS)},
                      cfg.JWT_SECRET, algorithm="HS256")


def hash_password(pw: str) -> str:
    salt = os.urandom(16)
    return salt.hex() + ":" + hashlib.pbkdf2_hmac("sha256", pw.encode(), salt, 120_000).hex()


def verify_password(pw: str, stored: str | None) -> bool:
    if not stored:
        return False
    salt, h = stored.split(":")
    cand = hashlib.pbkdf2_hmac("sha256", pw.encode(), bytes.fromhex(salt), 120_000).hex()
    return hmac.compare_digest(cand, h)


def get_principal(request: Request, _creds=Depends(_bearer)) -> Principal:
    token = None
    h = request.headers.get("authorization", "")
    if h.lower().startswith("bearer "):
        token = h[7:].strip()
    elif request.query_params.get("token"):
        token = request.query_params["token"]
    if not token:
        raise AppError(401, "UNAUTHENTICATED", "Missing bearer token")
    try:
        payload = jwt.decode(token, cfg.JWT_SECRET, algorithms=["HS256"])
    except jwt.ExpiredSignatureError:
        raise AppError(401, "TOKEN_EXPIRED", "Token has expired")
    except jwt.PyJWTError:
        raise AppError(401, "INVALID_TOKEN", "Token is invalid")
    if payload.get("role") not in ROLES or not payload.get("sub"):
        raise AppError(401, "INVALID_TOKEN", "Token is invalid")
    return Principal(payload["sub"], payload["role"])


def require(*roles: str):
    def dep(p: Principal = Depends(get_principal)) -> Principal:
        if roles and p.role not in roles:
            raise AppError(403, "FORBIDDEN", f"Requires role: {', '.join(roles)}")
        return p
    return dep


def seed_admin() -> None:
    with tx() as c:
        if not c.execute("SELECT 1 FROM users WHERE id='admin'").fetchone():
            c.execute("INSERT INTO users(id, role, name, password_hash, created_at) VALUES ('admin','admin','Admin',?,?)",
                      (hash_password(cfg.ADMIN_PASSWORD), time.time()))


router = APIRouter(prefix="/api/auth", tags=["auth"])


class RegisterIn(BaseModel):
    name: str = Field(min_length=1, max_length=80)
    role: str = Field(pattern="^(customer|restaurant|rider)$", description="admin cannot self-register")
    password: str = Field(min_length=6, max_length=128)
    lat: float | None = Field(None, ge=-90, le=90)
    lng: float | None = Field(None, ge=-180, le=180)
    capacity: int = Field(2, ge=1, le=6, description="riders only")


class LoginIn(BaseModel):
    id: str
    password: str


@router.post("/register", status_code=201, summary="Create a customer, restaurant or rider")
def register(body: RegisterIn):
    uid = new_id({"customer": "cus", "restaurant": "res", "rider": "rdr"}[body.role])
    with tx() as c:
        c.execute("INSERT INTO users(id, role, name, password_hash, lat, lng, capacity, created_at) VALUES (?,?,?,?,?,?,?,?)",
                  (uid, body.role, body.name, hash_password(body.password), body.lat, body.lng, body.capacity, time.time()))
    return {"id": uid, "role": body.role, "token": issue_token(uid, body.role)}


@router.post("/login", summary="Exchange id + password for a JWT")
def login(body: LoginIn):
    u = conn().execute("SELECT id, role, password_hash FROM users WHERE id=?", (body.id,)).fetchone()
    if not u or not verify_password(body.password, u["password_hash"]):
        raise AppError(401, "INVALID_CREDENTIALS", "Wrong id or password")
    return {"id": u["id"], "role": u["role"], "token": issue_token(u["id"], u["role"])}
