from typing import ClassVar

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
)

from .token_estimation import TokenEstimate

# Client-chosen conversation/agent session ID.  The gateway keys sticky
# sessions on it and forwards it upstream so backends with their own replica
# routing can keep a session on one prompt cache.
SESSION_HEADER = "X-ALCF-Session-ID"

# Where the gateway looks for the session ID; the first non-empty one wins. Only
# SESSION_HEADER is documented for direct clients: the rest are native harness
# session-affinity headers. The selected value is always forwarded upstream as
# SESSION_HEADER.
SESSION_HEADERS = (
    SESSION_HEADER,
    "X-Claude-Code-Session-Id",
    "session-id",
    "thread-id",
    "X-Session-Id",
    "x-session-affinity",
    "x-opencode-session",
    "X-OpenWebUI-Chat-Id",
)

# Authenticated caller, set by the gateway on every upstream request. Pilot
# replicas are only reachable through the gateway, so they may trust it, e.g. to
# confine filesystem paths to the caller's staging area.
UPSTREAM_USER_ID_HEADER = "X-First-User-Id"


class BaseModelAllowExtra(BaseModel):
    model_config = ConfigDict(extra="allow")


class BasePayload(BaseModelAllowExtra):
    """
    An inference request body. The endpoint it targets comes from the request
    URL and travels alongside the payload, never inside it.
    """

    # Whether a read timeout may be retried on another backend.
    retry_read_timeout: ClassVar[bool] = True
    model: str = Field(..., min_length=1)

    def estimate_tokens(
        self,
        _max_context: int | None,
        *,
        chars_per_token: float | None = None,  # noqa: ARG002
        output_estimate: float | None = None,  # noqa: ARG002
    ) -> TokenEstimate:
        """
        Estimate the request's total tokens from the payload and the model's
        maximum context.

        Defaults to an all-zero estimate; override for LLM request payloads.

        ``chars_per_token`` and ``output_estimate`` are optional per-user+model
        values learned from recent traffic; ``None`` uses the static defaults.
        """
        return TokenEstimate()
