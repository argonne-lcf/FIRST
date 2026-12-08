"""Redis runtime state access layer."""

from datetime import UTC, datetime
from typing import Any, cast

from pydantic import BaseModel, Field
from redis.asyncio import Redis

from first_common.schema.pilot import NodeMonitorStatus
from first_common.schema.resources.runtime import (
    AutoscalerModelRuntime,
    BackendRuntime,
    HealthAlertState,
    ModelRuntime,
    PilotJobRuntime,
)

from .keys import Keys


class PilotNodeTargets(BaseModel):
    """Fresh rank observations from the last successful pilot status."""

    incarnation: str = Field(pattern=r"^[0-9a-f]{32}$")
    nodes: list[NodeMonitorStatus]


def _parse_backend_runtime(inflight_raw: Any, errors_raw: Any) -> BackendRuntime:
    return BackendRuntime(
        inflight=int(inflight_raw) if inflight_raw else 0,
        cooldown_errors=int(errors_raw) if errors_raw else 0,
    )


def _parse_model_rejects(raw: dict[str, str]) -> tuple[int, datetime | None]:
    """Extract rejection counters from the model demand hash."""
    if not raw:
        return 0, None
    last_ts = raw.get("last_reject_ts")
    return (
        int(raw.get("capacity_rejects_total", "0")),
        datetime.fromtimestamp(float(last_ts), tz=UTC) if last_ts else None,
    )


class RedisRepo:
    def __init__(self, client: Redis) -> None:
        self.client = client

    async def get_backend_runtime(
        self, model_name: str, backend_id: str
    ) -> BackendRuntime:
        async with self.client.pipeline(transaction=False) as pipe:
            pipe.zcard(Keys.backend_inflight(model_name, backend_id))
            pipe.get(Keys.backend_errors(backend_id))
            inflight_raw, errors_raw = await pipe.execute()
        return _parse_backend_runtime(inflight_raw, errors_raw)

    async def get_many_backend_runtimes(
        self, keys: list[tuple[str, str]]
    ) -> list[BackendRuntime]:
        if not keys:
            return []
        async with self.client.pipeline(transaction=False) as pipe:
            for model_name, backend_id in keys:
                pipe.zcard(Keys.backend_inflight(model_name, backend_id))
                pipe.get(Keys.backend_errors(backend_id))
            results = await pipe.execute()

        out: list[BackendRuntime] = []
        for i in range(0, len(results), 2):
            out.append(_parse_backend_runtime(results[i], results[i + 1]))
        return out

    async def get_model_runtime(self, model_name: str) -> ModelRuntime:
        async with self.client.pipeline(transaction=False) as pipe:
            pipe.zcard(Keys.model_inflight(model_name))
            pipe.hgetall(Keys.model_rejects(model_name))
            inflight, rejects_raw = await pipe.execute()
        rejects, last_reject = _parse_model_rejects(rejects_raw)
        return ModelRuntime(
            total_inflight=int(inflight),
            capacity_rejects_total=rejects,
            last_capacity_reject=last_reject,
        )

    async def get_many_model_runtimes(
        self, model_names: list[str]
    ) -> list[ModelRuntime]:
        if not model_names:
            return []
        async with self.client.pipeline(transaction=False) as pipe:
            for name in model_names:
                pipe.zcard(Keys.model_inflight(name))
                pipe.hgetall(Keys.model_rejects(name))
            results = await pipe.execute()

        out: list[ModelRuntime] = []
        for i in range(0, len(results), 2):
            inflight = int(results[i])
            rejects, last_reject = _parse_model_rejects(results[i + 1])
            out.append(
                ModelRuntime(
                    total_inflight=inflight,
                    capacity_rejects_total=rejects,
                    last_capacity_reject=last_reject,
                )
            )
        return out

    async def get_cached_token(self, token_hash: str) -> str | None:
        # The client is built with decode_responses=True, so values are str.
        val = cast(
            "str | None", await self.client.get(Keys.token_introspect(token_hash))
        )
        return val or None

    async def set_cached_token(
        self, token_hash: str, value: str, ttl: int, nx: bool = False
    ) -> None:
        """Cache an introspection result.  With ``nx``, never replace an existing entry."""
        await self.client.set(Keys.token_introspect(token_hash), value, ex=ttl, nx=nx)

    async def set_pilot_job_runtime(
        self,
        uid: int,
        runtime: PilotJobRuntime,
        ttl: int = 120,
    ) -> None:
        await self.client.set(
            Keys.pilot_job_resources(uid),
            runtime.model_dump_json(),
            ex=ttl,
        )

    async def get_pilot_job_runtimes(
        self, uids: list[int]
    ) -> list[None | PilotJobRuntime]:
        keys = [Keys.pilot_job_resources(uid) for uid in uids]
        blobs = await self.client.mget(keys)
        return [
            PilotJobRuntime.model_validate_json(blob) if blob else None
            for blob in blobs
        ]

    async def set_pilot_node_targets(self, uid: int, targets: PilotNodeTargets) -> None:
        # Normal status polls are every 10 seconds. Do not advertise a cached
        # node indefinitely when its observer stops refreshing status.
        await self.client.set(
            Keys.pilot_node_targets(uid), targets.model_dump_json(), ex=30
        )

    async def get_pilot_node_targets(
        self, uids: list[int]
    ) -> list[PilotNodeTargets | None]:
        if not uids:
            return []
        blobs = await self.client.mget([Keys.pilot_node_targets(uid) for uid in uids])
        return [
            PilotNodeTargets.model_validate_json(blob) if blob else None
            for blob in blobs
        ]

    async def get_autoscaler_model_runtime(
        self, model_name: str
    ) -> AutoscalerModelRuntime:
        raw = await self.client.get(Keys.autoscaler_model(model_name))
        return (
            AutoscalerModelRuntime.model_validate_json(raw)
            if raw
            else AutoscalerModelRuntime()
        )

    async def set_autoscaler_model_runtime(
        self,
        model_name: str,
        rt: AutoscalerModelRuntime,
        # This is durable controller state, not a cache; the TTL is only a
        # garbage-collector for deleted models.
        ttl: int = 30 * 24 * 60 * 60,
    ) -> None:
        await self.client.set(
            Keys.autoscaler_model(model_name), rt.model_dump_json(), ex=ttl
        )

    async def get_health_alert_state(self) -> HealthAlertState:
        raw = await self.client.get(Keys.health_alert_state())
        return HealthAlertState.model_validate_json(raw) if raw else HealthAlertState()

    async def set_health_alert_state(
        self,
        state: HealthAlertState,
        ttl: int = 30 * 24 * 60 * 60,
    ) -> None:
        await self.client.set(
            Keys.health_alert_state(), state.model_dump_json(), ex=ttl
        )
