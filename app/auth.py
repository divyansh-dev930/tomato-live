from datetime import datetime, timedelta, timezone

import jwt
from fastapi import Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from app.config import settings
from app.errors import AppError

security = HTTPBearer(auto_error=False)


def create_token(actor_id: str, role: str) -> str:
    payload = {
        "sub": actor_id,
        "role": role,
        "exp": datetime.now(timezone.utc) + timedelta(days=30),
    }
    return jwt.encode(payload, settings.JWT_SECRET, algorithm=settings.JWT_ALGORITHM)


def get_current_actor(creds: HTTPAuthorizationCredentials = Depends(security)) -> dict:
    if not creds:
        raise AppError(401, "UNAUTHORIZED", "Missing Bearer token")
    try:
        payload = jwt.decode(
            creds.credentials,
            settings.JWT_SECRET,
            algorithms=[settings.JWT_ALGORITHM],
            options={"require": ["sub", "role", "exp"]},
        )
        return {"id": payload["sub"], "role": payload["role"]}
    except jwt.PyJWTError:
        raise AppError(401, "INVALID_TOKEN", "Invalid or expired JWT token")


def require_roles(*allowed_roles: str):
    def checker(actor: dict = Depends(get_current_actor)):
        if actor["role"] not in allowed_roles and actor["role"] != "admin":
            raise AppError(
                403,
                "FORBIDDEN",
                f"Role '{actor['role']}' is not allowed for this endpoint",
            )
        return actor

    return checker
