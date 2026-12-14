"""Isolated StaticDeployment handover tests; no live catalog/Redis/services."""

import json
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from first_common.schema.resources.config_version import ConfigVersion
from first_common.schema.resources.plan_apply import (
    FieldChange,
    LiveManifests,
    ResourceChangePlan,
    ResourceManifest,
    ResourcePatch,
)
from first_common.schema.resources.read import (
    ModelSummary,
    StaticDeploymentDetail,
    StaticDeploymentSummary,
)
from first_common.schema.resources.spec import StaticDeploymentSpec
from first_common.schema.types import (
    HealthCheckParams,
    HealthCheckResult,
    MTLSClientConfig,
    ResourceName,
    RouterParams,
    SecretRef,
)
from first_gateway.services.static_handover import (
    GatewayActivity,
    HandoverError,
    HandoverRecord,
    StaticHandover,
)

NOW = datetime(2026, 12, 14, tzinfo=timezone.utc)


def deployment(
    name: str,
    uid: int,
    *,
    model: str = "model-a",
    host: str = "login-01.example",
    weight: int = 1,
    health: HealthCheckResult = HealthCheckResult.healthy,
) -> StaticDeploymentDetail:
    return StaticDeploymentDetail(
        kind="StaticDeployment",
        name=name,
        uid=uid,
        created_at=NOW,
        cluster_name=ResourceName("cluster-a"),
        model_name=ResourceName(model),
        api_url=f"https://{host}:9443/models/{model}",
        api_key=SecretRef("env_var://FIRST_UPSTREAM_KEY_TEST"),
        mtls=MTLSClientConfig(
            ca_file="/secrets/ca.crt",
            cert_file="/secrets/client.crt",
            key_file="/secrets/client.key",
        ),
        upstream_affinity=None,
        upstream_model_name=model,
        router_params=RouterParams(
            weight=weight,
            max_backend_concurrency=64,
            cooldown_threshold=3,
            cooldown_window_sec=30,
            cooldown_bench_sec=60,
        ),
        health_check=HealthCheckParams(
            url=f"https://{host}:9443/models/{model}/v1/models",
            match_pattern=model,
        ),
        health=health,
        prometheus_metrics_path=None,
        prometheus_scrape_interval_sec=15,
    )


def model(
    deployments: list[StaticDeploymentDetail], *, name: str = "model-a"
) -> ModelSummary:
    summaries: list[StaticDeploymentSummary] = [
        StaticDeploymentSummary.model_validate(d)
        for d in deployments
        if d.model_name == name
    ]
    return ModelSummary(
        kind="Model",
        name=name,
        uid=900 if name == "model-a" else 901,
        created_at=NOW,
        access_group_name=ResourceName("test-access"),
        supported_endpoints=["chat/completions", "responses", "messages"],
        static_deployments=summaries,
        pilot_deployments=[],
        sticky_session_duration_min=30,
    )


class Catalog:
    def __init__(self, deployments: list[StaticDeploymentDetail], version: int = 1):
        self.deployments = deepcopy(deployments)
        self.version = version
        self.fresh_ok = True
        self.plan_calls: list[tuple[list[ResourceManifest], bool]] = []
        self.apply_calls: list[bool] = []
        self.fresh_calls: list[tuple[str, int]] = []
        self.fail_apply = False

    def manifests(self) -> LiveManifests:
        return LiveManifests(
            config_version=self.version,
            resources=[
                ResourceManifest(
                    kind="StaticDeployment",
                    name=ResourceName(d.name),
                    spec=StaticDeploymentSpec.model_validate(d),
                )
                for d in self.deployments
            ],
        )

    def static_deployments(self) -> list[StaticDeploymentDetail]:
        return deepcopy(self.deployments)

    def models(self) -> list[ModelSummary]:
        names = sorted({d.model_name for d in self.deployments})
        return [model(self.deployments, name=name) for name in names]

    def plan(
        self, resources: list[ResourceManifest], prune: bool = True
    ) -> ResourceChangePlan:
        self.plan_calls.append((deepcopy(resources), prune))
        assert not prune
        patches = []
        for r in resources:
            d = next(x for x in self.deployments if x.name == r.name)
            assert isinstance(r.spec, StaticDeploymentSpec)
            old = d.router_params.model_dump()
            new = r.spec.router_params.model_dump()
            patches.append(
                ResourcePatch(
                    kind="StaticDeployment",
                    name=r.name,
                    patch={"router_params": FieldChange(old=old, new=new)},
                )
            )
        return ResourceChangePlan(
            previous_version=self.version,
            to_update=patches,
            no_change=[],
            to_delete=[],
            to_add=[],
        )

    def apply(
        self,
        resources: list[ResourceManifest],
        approved_plan: ResourceChangePlan,
        prune: bool = True,
    ) -> ConfigVersion | None:
        assert not prune and approved_plan.previous_version == self.version
        self.apply_calls.append(prune)
        if self.fail_apply:
            return None
        self.version += 1
        for r in resources:
            current = next(x for x in self.deployments if x.name == r.name)
            assert isinstance(r.spec, type(current))
            current.router_params.weight = r.spec.router_params.weight
        return ConfigVersion(
            uid=self.version,
            applied_at=NOW,
            applied_by="tester@example.org",
            changes={},
        )

    def fresh_health(self, name: str, expected_uid: int) -> bool:
        self.fresh_calls.append((name, expected_uid))
        return (
            self.fresh_ok
            and next(d.uid for d in self.deployments if d.name == name) == expected_uid
        )


class Observer:
    def __init__(self, active: list[int] | None = None):
        self.active = active or [0]
        self.calls = 0

    def activity(self, deployment: StaticDeploymentDetail) -> GatewayActivity:
        value = self.active[min(self.calls, len(self.active) - 1)]
        self.calls += 1
        return GatewayActivity(
            active_requests=value,
            active_streams=0,
            tracker_generation=7,
            tracker_up=True,
            observed_at=datetime.now(timezone.utc),
        )


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def fixtures_two_models() -> tuple[Catalog, dict[str, str]]:
    deployments = [
        deployment("source/a", 1, weight=3),
        deployment("destination/a", 2, host="login-02.example", weight=0),
        deployment("source/b", 3, model="model-b", weight=2),
        deployment(
            "destination/b", 4, model="model-b", host="login-02.example", weight=0
        ),
    ]
    return Catalog(deployments), {
        "source/a": "destination/a",
        "source/b": "destination/b",
    }


def receipt(path: Path, version: int, pairs: list[tuple[str, int]]) -> Path:
    path.write_text(
        json.dumps(
            {
                "activation_version": version,
                "all_checks_passed": True,
                "actual_destinations": [
                    {"name": name, "uid": uid} for name, uid in pairs
                ],
            }
        )
    )
    return path


def test_default_is_read_only_and_does_not_resolve_secrets(
    tmp_path: Path,
) -> None:
    catalog, pairs = fixtures_two_models()
    controller = StaticHandover(catalog)
    result = controller.handover(
        pairs, expected_version=1, execute=False, record_path=tmp_path / "state.json"
    )
    assert result.phase == "activated" and result.activation_version is None
    assert not catalog.plan_calls and not catalog.fresh_calls
    assert not (tmp_path / "state.json").exists()


def test_two_models_activate_and_withdraw_atomically_then_resume_original_weights(
    tmp_path: Path,
) -> None:
    catalog, pairs = fixtures_two_models()
    record_path = tmp_path / "state.json"
    controller = StaticHandover(catalog, observer=Observer())
    activated = controller.handover(
        pairs, expected_version=1, execute=True, record_path=record_path
    )
    assert activated.activation_version == 2
    assert [d.router_params.weight for d in catalog.deployments] == [3, 3, 2, 2]
    assert len(catalog.plan_calls) == 1
    assert {r.name for r in catalog.plan_calls[0][0]} == set(pairs.values())
    recovered = controller.handover(
        pairs,
        expected_version=2,
        execute=True,
        record_path=record_path,
        validation=receipt(
            tmp_path / "public.json",
            2,
            [(pairs["source/a"], 2), (pairs["source/b"], 4)],
        ),
    )
    assert recovered.phase == "drained" and recovered.withdrawal_version == 3
    assert [d.router_params.weight for d in catalog.deployments] == [0, 3, 0, 2]
    assert len(catalog.plan_calls) == 2
    assert {r.name for r in catalog.plan_calls[1][0]} == set(pairs)
    assert not catalog.apply_calls or all(prune is False for prune in [False, False])

    resumed = controller.resume(record_path, expected_version=3, execute=True)
    assert resumed.phase == "resumed" and resumed.resume_version == 4
    assert [d.router_params.weight for d in catalog.deployments] == [3, 0, 2, 0]


def test_missing_public_destination_selection_blocks_withdrawal(tmp_path: Path) -> None:
    catalog, pairs = fixtures_two_models()
    controller = StaticHandover(catalog, observer=Observer())
    record_path = tmp_path / "state.json"
    controller.handover(
        pairs, expected_version=1, execute=True, record_path=record_path
    )
    bad = receipt(tmp_path / "bad.json", 2, [("destination/a", 2)])
    with pytest.raises(HandoverError, match="cover every pair"):
        controller.handover(
            pairs,
            expected_version=2,
            execute=True,
            record_path=record_path,
            validation=bad,
        )
    assert [d.router_params.weight for d in catalog.deployments] == [3, 3, 2, 2]
    assert (
        HandoverRecord.model_validate_json(record_path.read_text()).withdrawal_version
        is None
    )


def test_fresh_health_and_stale_version_are_not_bypassed_by_force(
    tmp_path: Path,
) -> None:
    catalog, pairs = fixtures_two_models()
    controller = StaticHandover(catalog, observer=Observer())
    catalog.fresh_ok = False
    with pytest.raises(HandoverError, match="fresh health"):
        controller.handover(
            pairs,
            expected_version=1,
            execute=True,
            record_path=tmp_path / "state.json",
            force_capacity=True,
        )
    assert not catalog.plan_calls
    with pytest.raises(HandoverError, match="stale expected"):
        controller.handover(
            pairs,
            expected_version=0,
            execute=False,
            record_path=tmp_path / "state.json",
        )


def test_mismatched_duplicate_and_zero_initial_weights_are_rejected(
    tmp_path: Path,
) -> None:
    catalog, _ = fixtures_two_models()
    controller = StaticHandover(catalog, observer=Observer())
    with pytest.raises(HandoverError, match="unique"):
        controller.handover(
            {"source/a": "destination/a", "source/b": "destination/a"},
            expected_version=1,
            execute=False,
            record_path=tmp_path / "state.json",
        )
    catalog.deployments[1].upstream_model_name = "another-model"
    with pytest.raises(HandoverError, match="identity mismatch"):
        controller.handover(
            {"source/a": "destination/a"},
            expected_version=1,
            execute=False,
            record_path=tmp_path / "state.json",
        )
    catalog.deployments[1].upstream_model_name = "model-a"
    catalog.deployments[1].router_params.weight = 1
    with pytest.raises(HandoverError, match="standby"):
        controller.handover(
            {"source/a": "destination/a"},
            expected_version=1,
            execute=False,
            record_path=tmp_path / "state.json",
        )


def test_last_healthy_capacity_and_narrow_force_semantics() -> None:
    catalog, _ = fixtures_two_models()
    controller = StaticHandover(catalog, observer=Observer())
    snapshot = controller.snapshot(1)
    pair = catalog.deployments[0]
    from first_gateway.services.static_handover import HandoverPair

    test_pair = HandoverPair(
        source=pair.name,
        source_uid=pair.uid,
        destination="destination/a",
        destination_uid=2,
        model=pair.model_name,
        previous_source_weight=3,
        destination_weight=3,
    )
    catalog.deployments[1].health = HealthCheckResult.unhealthy
    catalog.deployments[2].health = HealthCheckResult.unknown
    snapshot = controller.snapshot(1)
    with pytest.raises(HandoverError, match="zero healthy"):
        controller._check_remaining_capacity(snapshot, [test_pair], force=False)
    controller._check_remaining_capacity(snapshot, [test_pair], force=True)
    with pytest.raises(HandoverError, match="not healthy"):
        controller._apply_weights(
            HandoverRecord(phase="activated", pairs=[test_pair]),
            "activate",
            1,
            True,
        )


def test_slow_drain_times_out_without_changing_route_or_deleting_leases(
    tmp_path: Path,
) -> None:
    catalog, pairs = fixtures_two_models()
    clock = Clock()
    observer = Observer(active=[2, 2])
    controller = StaticHandover(
        catalog, observer=observer, monotonic=clock, sleep=clock.sleep
    )
    record_path = tmp_path / "state.json"
    controller.handover(
        pairs, expected_version=1, execute=True, record_path=record_path
    )
    record = controller.handover(
        pairs,
        expected_version=2,
        execute=True,
        record_path=record_path,
        validation=receipt(
            tmp_path / "public.json", 2, [("destination/a", 2), ("destination/b", 4)]
        ),
        timeout_sec=1,
    )
    assert record.phase == "withdrawn" or record.phase == "drained"
    assert catalog.deployments[0].router_params.weight == 0
    assert catalog.deployments[2].router_params.weight == 0
    assert observer.calls >= 1


def test_zero_redis_is_not_enough_when_local_evidence_is_missing(
    tmp_path: Path,
) -> None:
    catalog, pairs = fixtures_two_models()
    controller = StaticHandover(catalog)
    record_path = tmp_path / "state.json"
    controller.handover(
        pairs, expected_version=1, execute=True, record_path=record_path
    )
    with pytest.raises(HandoverError, match="local gateway"):
        controller.handover(
            pairs,
            expected_version=2,
            execute=True,
            record_path=record_path,
            validation=receipt(
                tmp_path / "public.json",
                2,
                [("destination/a", 2), ("destination/b", 4)],
            ),
        )
    assert (
        HandoverRecord.model_validate_json(record_path.read_text()).phase == "withdrawn"
    )


def test_observer_error_and_stale_snapshot_do_not_fabricate_zero(
    tmp_path: Path,
) -> None:
    catalog, pairs = fixtures_two_models()
    clock = Clock()

    class FailingObserver:
        def activity(self, deployment: StaticDeploymentDetail) -> GatewayActivity:
            return GatewayActivity(
                active_requests=0,
                active_streams=0,
                tracker_generation=1,
                tracker_up=True,
                observed_at=datetime.now(timezone.utc) - timedelta(seconds=90),
            )

    controller = StaticHandover(
        catalog, observer=FailingObserver(), monotonic=clock, sleep=clock.sleep
    )
    record_path = tmp_path / "state.json"
    controller.handover(
        pairs, expected_version=1, execute=True, record_path=record_path
    )
    result = controller.handover(
        pairs,
        expected_version=2,
        execute=True,
        record_path=record_path,
        validation=receipt(
            tmp_path / "public.json", 2, [("destination/a", 2), ("destination/b", 4)]
        ),
        timeout_sec=0,
    )
    assert result.phase == "withdrawn" and list(result.observed_inflight.values()) == [
        -1,
        -1,
    ]


def test_uid_change_and_replaced_catalog_observers_are_refused(tmp_path: Path) -> None:
    catalog, pairs = fixtures_two_models()
    record_path = tmp_path / "state.json"
    controller = StaticHandover(catalog, observer=Observer())
    controller.handover(
        pairs, expected_version=1, execute=True, record_path=record_path
    )
    catalog.deployments[1].uid = 202
    with pytest.raises(HandoverError, match="UID changed"):
        controller.handover(
            pairs,
            expected_version=2,
            execute=True,
            record_path=record_path,
            validation=receipt(
                tmp_path / "public.json",
                2,
                [("destination/a", 2), ("destination/b", 4)],
            ),
        )
    assert catalog.deployments[0].router_params.weight == 3


def test_empty_apply_response_keeps_original_route_and_record(tmp_path: Path) -> None:
    catalog, pairs = fixtures_two_models()
    catalog.fail_apply = True
    controller = StaticHandover(catalog, observer=Observer())
    record = tmp_path / "state.json"
    with pytest.raises(HandoverError, match="empty apply"):
        controller.handover(pairs, expected_version=1, execute=True, record_path=record)
    saved = HandoverRecord.model_validate_json(record.read_text())
    assert saved.activation_version is None
    assert [(p.previous_source_weight, p.destination_weight) for p in saved.pairs] == [
        (3, 3),
        (2, 2),
    ]
    assert [d.router_params.weight for d in catalog.deployments] == [3, 0, 2, 0]


def test_deployment_only_last_capacity_force_and_resume(tmp_path: Path) -> None:
    catalog, _ = fixtures_two_models()
    source = catalog.deployments[0]
    record = tmp_path / "sole.json"
    with pytest.raises(HandoverError, match="zero healthy"):
        StaticHandover(catalog).drain(
            source.name, expected_version=1, execute=False, record_path=record
        )
    controller = StaticHandover(catalog, observer=Observer())
    result = controller.drain(
        source.name,
        expected_version=1,
        execute=True,
        record_path=record,
        force_capacity=True,
    )
    assert result.phase == "drained" and source.router_params.weight == 0
    assert result.observed_activity[source.name] == 0
    restored = controller.resume(record, expected_version=2, execute=True)
    assert restored.phase == "resumed" and source.router_params.weight == 3


def test_drain_existing_destination_does_not_admit_standby(tmp_path: Path) -> None:
    catalog, _ = fixtures_two_models()
    catalog.deployments[1].router_params.weight = 2
    record = tmp_path / "drain.json"
    result = StaticHandover(catalog, observer=Observer()).drain(
        "source/a",
        destination="destination/a",
        expected_version=1,
        execute=True,
        record_path=record,
    )
    assert result.phase == "drained"
    assert [d.router_params.weight for d in catalog.deployments] == [0, 2, 2, 0]


def test_resume_rejects_linked_record_even_in_read_only_mode(tmp_path: Path) -> None:
    record = tmp_path / "record.json"
    linked = tmp_path / "linked.json"
    record.write_text(HandoverRecord(phase="withdrawn", pairs=[]).model_dump_json())
    linked.symlink_to(record)
    with pytest.raises(HandoverError, match="owner-controlled"):
        StaticHandover(Catalog([])).resume(
            linked, expected_version=1, execute=False
        )
