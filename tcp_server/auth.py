import base64
import hashlib
import hmac
import json
import os
import secrets
import time

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LEGACY_USERS_FILE = os.path.join(BASE_DIR, "users.json")

ITERATIONS = 100_000
TOKEN_SECRET = os.environ.get("CHAT_SECRET_KEY", "change-this-secret-in-prod").encode("utf-8")
TOKEN_TTL = 86400  # 24 hours


def hash_password(password: str) -> str:
    """Returns 'salt_hex:hash_hex' using PBKDF2-HMAC-SHA256."""
    salt_hex = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt_hex), ITERATIONS)
    return f"{salt_hex}:{dk.hex()}"


def verify_password(password: str, stored_value: str | None) -> bool:
    """Verifies a password against a stored 'salt_hex:hash_hex' string."""
    if not stored_value or ":" not in stored_value:
        return False

    salt_hex, expected_hash = stored_value.split(":", 1)
    actual_dk = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), bytes.fromhex(salt_hex), ITERATIONS
    )
    return hmac.compare_digest(expected_hash, actual_dk.hex())


def generate_token(user_id: int, username: str) -> str:
    """Creates a signed, expiring bearer token using HMAC-SHA256."""
    payload = {
        "user_id": user_id,
        "username": username,
        "exp": int(time.time()) + TOKEN_TTL,
    }
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    b64_payload = base64.urlsafe_b64encode(raw).decode("ascii")
    sig = hmac.new(TOKEN_SECRET, b64_payload.encode("ascii"), hashlib.sha256).hexdigest()
    return f"{b64_payload}.{sig}"


def verify_token(token: str) -> dict | None:
    """Validates token signature and expiry. Returns payload dict or None."""
    if not token or "." not in token:
        return None

    b64_payload, provided_sig = token.rsplit(".", 1)
    expected_sig = hmac.new(
        TOKEN_SECRET, b64_payload.encode("ascii"), hashlib.sha256
    ).hexdigest()

    if not hmac.compare_digest(expected_sig, provided_sig):
        return None

    try:
        payload = json.loads(base64.urlsafe_b64decode(b64_payload.encode("ascii")))
    except (ValueError, json.JSONDecodeError):
        return None

    if payload.get("exp", 0) < int(time.time()):
        return None

    return payload


def load_legacy_users() -> dict:
    """Reads any old users.json accounts so they can be migrated to SQLite."""
    if not os.path.exists(LEGACY_USERS_FILE):
        return {}
    try:
        with open(LEGACY_USERS_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except (json.JSONDecodeError, OSError):
        return {}