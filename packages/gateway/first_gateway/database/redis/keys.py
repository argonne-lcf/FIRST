from typing import Literal


class Keys:
    """Redis key builders — the single source of truth for all key patterns.

    Every Redis key used by the gateway MUST be constructed here.
    Lua scripts receive pre-built keys via KEYS[] and never assemble keys
    from prefix strings.
    """

    @staticmethod
    def config() -> str:
        """The Main Router Configuration Blob"""
        return "router-cfg"

    @staticmethod
    def backend_inflight(model: str, backend_id: str) -> str:
        """ZSET request_id → admit_ts. ZCARD = per-backend inflight."""
        return f"rt:model:{model}:backend:{backend_id}:inflight"

    @staticmethod
    def user_inflight(model: str, user_id: str) -> str:
        """ZSET request_id → admit_ts. ZCARD = user concurrency."""
        return f"rt:user-inflight:{model}:{user_id}"

    @staticmethod
    def model_inflight(model: str) -> str:
        """ZSET request_id → admit_ts. ZCARD = model total inflight."""
        return f"rt:model:{model}:inflight"

    @staticmethod
    def model_rejects(model: str) -> str:
        """HASH {capacity_rejects_total, last_reject_ts}."""
        return f"rt:model:{model}:rejects"

    @staticmethod
    def backend_errors(backend_id: str) -> str:
        """Error counter with TTL; count >= threshold IS the cooldown bench."""
        return f"rt:backend:{backend_id}:errors"

    @staticmethod
    def sticky_session(
        model: str, deployment: str | None, user_id: str, session_id: str
    ) -> str:
        """STRING backend_id with TTL: the backend a session was last admitted to.

        Federated requests and requests pinned to a deployment are separate
        sessions.  ``session_id`` is last since it is client-supplied.
        """
        scope = f"dep:{deployment}" if deployment else "fed"
        return f"rt:sticky:{model}:{scope}:{user_id}:{session_id}"

    @staticmethod
    def reservation(request_id: str) -> str:
        """JSON blob written by admit, read/deleted by settle."""
        return f"rt:reserve:{request_id}"

    @staticmethod
    def deadlines() -> str:
        """ZSET of request_ids scored by deadline timestamp."""
        return "rt:deadlines"

    @staticmethod
    def user_rate_limit(
        model: str, user: str, resource: Literal["tokens", "rpm"]
    ) -> str:
        """Per-user, per-model TPM/RPM Bucket Arrival Times"""
        return f"quota:{model}:{user}:{resource}"

    @staticmethod
    def usage_ewma(
        model: str,
        user: str,
        metric: Literal["input_token_chars", "output_token"],
    ) -> str:
        """Per-user, per-model EWMA used to sharpen preflight token estimates.

        ``input_token_chars`` is the learned chars-per-input-token ratio;
        ``output_token`` is the learned mean output token count.
        """
        return f"usage:{model}:{user}:{metric}_ewma"

    @staticmethod
    def backend_inflight_scan_pattern() -> str:
        """SCAN match pattern for all per-backend inflight ZSETs.
        Keep in sync with backend_inflight()."""
        return "rt:model:*:backend:*:inflight"

    @staticmethod
    def user_inflight_scan_pattern() -> str:
        """SCAN match pattern for all per-user inflight ZSETs.
        Keep in sync with user_inflight()."""
        return "rt:user-inflight:*"

    @staticmethod
    def model_inflight_scan_pattern() -> str:
        """SCAN match pattern for all per-model reservation ZSETs.
        Keep in sync with model_inflight()."""
        return "rt:model:*:inflight"

    @staticmethod
    def token_introspect(token_hash: str) -> str:
        """Cached token introspection result, keyed by SHA-256 of the bearer token."""
        return f"auth:token_introspect:{token_hash}"

    @staticmethod
    def pilot_job_resources(uid: int) -> str:
        """JSON Blob of serialized PilotResources"""
        return f"pilot_job:{uid}:resources"

    @staticmethod
    def pilot_node_targets(uid: int) -> str:
        """Short-lived node monitor discovery receipt for one pilot."""
        return f"pilot_job:{uid}:node_targets"

    @staticmethod
    def autoscaler_model(model: str) -> str:
        """JSON blob of AutoscalerModelRuntime (EWMA, reject window, scaledown candidates)."""
        return f"rt:model:{model}:autoscaler"

    @staticmethod
    def health_alert_state() -> str:
        """Singleton JSON blob of HealthAlertState (committed + staging + timers)."""
        return "health-alerter:state"
