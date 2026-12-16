from datetime import datetime
from functools import cached_property
from typing import Any, AsyncIterator, Literal, Self

from pydantic import BaseModel, field_validator
from redis.asyncio import Redis

from first_common.schema.resources.spec import RetiredDeployment
from first_common.schema.types import (
    MTLSClientConfig,
    OverloadPolicy,
    RouterParams,
    UsagePolicy,
    normalize_proxy_path,
)

from .keys import Keys
from .pubsub import Channel, RedisPubSub


class BackendConfig(BaseModel):
    id: str
    model_url: str
    backend_model_name: str
    api_key: str | None
    # Client certificate set for static upstreams that require mutual TLS
    mtls: MTLSClientConfig | None = None


class DeploymentConfig(BaseModel):
    kind: Literal["pilot", "static"]
    name: str
    cluster_name: str
    router_params: RouterParams
    prometheus_metrics_path: str | None
    prometheus_scrape_interval_sec: int
    backends: list[BackendConfig]

    # Cold-start hints (pilot deployments only) so the 503 path can tell the
    # caller when a replica is expected to be ready.
    incoming: bool = False  # A replica is on the way
    earliest_placed_at: datetime | None = None  # oldest placed_at among incoming
    last_startup_sec: float | None = None  # most recent placed -> ready duration

    # The hosting cluster's maintenance notice, reported on 503s.
    maintenance_notice: str | None = None

    # Why this deployment, with nothing serving, cannot get a replica serving
    # without outside help (halted, not autoscaled, unplaceable); None if it
    # can. The 503 path fails fast when every deployment is blocked.
    blocked: str | None = None

    def startup_eta_sec(self, now: datetime) -> float | None:
        """Seconds until the earliest incoming replica is expected to be ready."""
        if self.earliest_placed_at is None or self.last_startup_sec is None:
            return None
        elapsed = (now - self.earliest_placed_at).total_seconds()
        return max(0.0, self.last_startup_sec - elapsed)


class ModelConfig(BaseModel):
    name: str
    aliases: list[str]
    allowed_groups: list[str]
    allowed_domains: list[str]
    supported_endpoints: list[str]
    max_model_len: int | None = None
    created_at: datetime | None = None
    display_name: str | None = None
    capabilities: dict[str, Any] = {}
    usage_limits: UsagePolicy
    overload: OverloadPolicy
    deployments: list[DeploymentConfig]
    retired: bool = False
    retired_deployments: list[RetiredDeployment] = []
    sticky_session_duration_min: int = 0

    def retired_deployment(self, name: str) -> RetiredDeployment | None:
        return next((d for d in self.retired_deployments if d.name == name), None)

    @field_validator("supported_endpoints")
    @classmethod
    def normalize_endpoints(cls, v: list[str]) -> list[str]:
        return [normalize_proxy_path(e) for e in v]


class RouterConfig(BaseModel):
    """
    The contract between the control plane and data plane.

    The Control Plane is the sole writer of the RouterConfig: it coalesces
    information about all model instances that are running and routeable.
    Pilot deployments are listed even when they have no routable backend
    (an empty `backends` list) so that their cold-start hints are available
    to the data plane; static deployments are omitted when unhealthy, unless
    their cluster is under maintenance (then listed without backends so the
    notice reaches the caller).

    The apiserver is the sole reader of the RouterConfig: it uses this
    live-updating configuration snapshot to route incoming traffic to model backends.
    """

    version: int = 0
    models: list[ModelConfig] = []

    @cached_property
    def models_by_name(self) -> dict[str, ModelConfig]:
        return {model.name: model for model in self.models}

    @cached_property
    def models_by_alias(self) -> dict[str, ModelConfig]:
        return {alias: model for model in self.models for alias in model.aliases}

    @classmethod
    async def load(cls, client: Redis) -> Self:
        raw = await client.get(Keys.config())
        return cls.model_validate_json(raw) if raw else cls()

    async def publish(self, client: Redis) -> int:
        """Atomically swap the blob (version bumped) and notify subscribers.

        A plain SET of the whole document is the atomicity mechanism: readers
        can never observe a torn config.  Callers should coalesce membership
        churn (1-2 s debounce) rather than publish per event.
        """
        self.version += 1
        await client.set(Keys.config(), self.model_dump_json())
        await RedisPubSub(client).publish(Channel.router_cfg_updated, str(self.version))
        return self.version

    @classmethod
    async def subscribe(cls, client: Redis) -> AsyncIterator[Self]:
        """Yield fresh configs as versions are announced (poll fallback is the
        caller's job).  Convenience for the snapshot manager."""
        pubsub = RedisPubSub(client)

        async for _ in pubsub.subscribe(Channel.router_cfg_updated):
            cfg = await cls.load(client)
            yield cfg
