"""Request-scoped upstream affinity without exposing raw user/session identity."""

from __future__ import annotations

import base64
import hashlib
import hmac

from .schema.types import UpstreamAffinityPolicy

SESSION_HEADER = "X-ALCF-Session-ID"
MAX_SESSION_ID_BYTES = 128

# These validated vLLM request protocols expose cache_salt. Messages, health
# and metrics deliberately do not.
CACHE_SALT_ENDPOINTS = frozenset(
    {
        "chat/completions",
        "completions",
        "responses",
        "embeddings",
        "pooling",
        "classify",
        "score",
    }
)


class UpstreamAffinityConfigurationError(RuntimeError):
    """An opted-in upstream policy cannot safely derive request identity."""


def validate_session_id(value: str | None) -> str | None:
    """Validate the optional visible-ASCII conversation/branch identifier."""
    if value is None or value == "":
        return None
    try:
        encoded = value.encode("ascii")
    except UnicodeEncodeError as exc:
        raise ValueError(
            f"{SESSION_HEADER} must contain at most {MAX_SESSION_ID_BYTES} visible ASCII bytes"
        ) from exc
    if len(encoded) > MAX_SESSION_ID_BYTES or any(
        byte < 0x21 or byte > 0x7E for byte in encoded
    ):
        raise ValueError(
            f"{SESSION_HEADER} must contain at most {MAX_SESSION_ID_BYTES} visible ASCII bytes"
        )
    return value


def _secret(policy: UpstreamAffinityPolicy) -> bytes:
    # Resolve just-in-time: no resolved value or fingerprint goes to Redis or
    # the diagnostic catalog, and rotations do not require a config update.
    try:
        value = policy.secret_ref.resolve().get_secret_value()
    except (OSError, ValueError) as exc:
        raise UpstreamAffinityConfigurationError(
            "configured upstream affinity secret is unavailable"
        ) from exc
    secret = value.encode("utf-8")
    if len(secret) < 32:
        raise UpstreamAffinityConfigurationError(
            "configured upstream affinity secret must contain at least 32 bytes"
        )
    return secret


def hmac_base64url(secret: bytes, fields: tuple[str, ...]) -> str:
    message = b"\0".join(field.encode("utf-8") for field in fields)
    digest = hmac.new(secret, message, hashlib.sha256).digest()
    return base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")


def derive_cache_salt(secret: bytes, user_id: str, model_slug: str) -> str:
    return hmac_base64url(secret, ("minerva-cache-v1", user_id, model_slug))


def derive_affinity_key(
    secret: bytes,
    user_id: str,
    model_slug: str,
    session_id: str | None,
) -> str:
    return hmac_base64url(
        secret,
        (
            "minerva-affinity-v1",
            user_id,
            model_slug,
            session_id if session_id is not None else "user-default",
        ),
    )


def derive_request_values(
    policy: UpstreamAffinityPolicy,
    user_id: str | None,
    model_slug: str,
    session_id: str | None,
) -> tuple[dict[str, str], str]:
    """Return the trusted header and model-scoped cache salt for a policy."""
    if policy.compatibility != "minerva-v1":  # pragma: no cover - schema rejects
        raise UpstreamAffinityConfigurationError("unsupported affinity compatibility")
    if not user_id:
        raise UpstreamAffinityConfigurationError(
            "authenticated user identity is unavailable for upstream affinity"
        )
    secret = _secret(policy)
    key = derive_affinity_key(secret, user_id, model_slug, session_id)
    return {policy.header_name: key}, derive_cache_salt(secret, user_id, model_slug)


def apply_to_payload(
    payload: dict[str, object],
    endpoint: str,
    policy: UpstreamAffinityPolicy | None,
    user_id: str | None,
    model_slug: str,
    session_id: str | None,
) -> tuple[dict[str, object], dict[str, str]]:
    """Overwrite internal fields only for a deployment that explicitly opted in."""
    if policy is None:
        return dict(payload), {}
    headers, salt = derive_request_values(policy, user_id, model_slug, session_id)
    outgoing = dict(payload)
    if policy.cache_salt and endpoint in CACHE_SALT_ENDPOINTS:
        outgoing["cache_salt"] = salt
    else:
        outgoing.pop("cache_salt", None)
    return outgoing, headers
