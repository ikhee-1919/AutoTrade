from __future__ import annotations

import hashlib
import uuid
from urllib.parse import urlencode

import jwt


def generate_jwt(access_key: str, secret_key: str, query_params: dict[str, str] | None = None) -> str:
    payload: dict[str, str] = {
        "access_key": access_key,
        "nonce": str(uuid.uuid4()),
    }
    if query_params:
        query_string = urlencode(query_params)
        query_hash = hashlib.sha512(query_string.encode("utf-8")).hexdigest()
        payload["query_hash"] = query_hash
        payload["query_hash_alg"] = "SHA512"

    token = jwt.encode(payload, secret_key, algorithm="HS256")
    if isinstance(token, bytes):
        return token.decode("utf-8")
    return token
