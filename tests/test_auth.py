from __future__ import annotations

import jwt

from app.exchange.auth import generate_jwt


def test_generate_jwt_contains_required_claims() -> None:
    token = generate_jwt("ak", "sk")
    decoded = jwt.decode(token, "sk", algorithms=["HS256"])
    assert decoded["access_key"] == "ak"
    assert "nonce" in decoded
