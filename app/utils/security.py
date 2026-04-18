from __future__ import annotations

from typing import Any

SENSITIVE_KEYS = {"access_key", "secret_key", "authorization", "jwt", "token"}


def mask_secret(value: str, keep: int = 3) -> str:
    if not value:
        return ""
    if len(value) <= keep * 2:
        return "***"
    return f"{value[:keep]}***{value[-keep:]}"


def sanitize_payload(payload: dict[str, Any]) -> dict[str, Any]:
    masked: dict[str, Any] = {}
    for key, value in payload.items():
        if key.lower() in SENSITIVE_KEYS:
            masked[key] = "***"
        else:
            masked[key] = value
    return masked
