"""Read-only-by-default generic StaticDeployment handover operations."""

import fcntl
import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Annotated, cast

import typer

from first_common.schema.resources.read import StaticDeploymentDetail

from ..services.static_handover import GatewayActivity, HandoverError, StaticHandover
from .client import AdminClient

cli = typer.Typer(
    no_args_is_help=True, help="Versioned StaticDeployment handover and drain"
)
ExpectedVersion = Annotated[int, typer.Option(min=0)]
Execute = Annotated[bool, typer.Option(help="Apply changes; default is read-only.")]
RecordPath = Annotated[Path, typer.Option(help="Private resumable operation record.")]
ObservationURL = Annotated[
    list[str],
    typer.Option(
        help="Repeated HOST=https://login:9443/nodes/login/system/metrics gateway observation."
    ),
]


@contextmanager
def _locked(
    client: AdminClient, path: Path, execute: bool, observations: list[str]
) -> Iterator[StaticHandover]:
    """Serialize one record, never delete its lock or an invocation's request leases."""
    if not path.is_absolute():
        raise HandoverError("the operation record must be an absolute path")
    observation_map: dict[str, str] = {}
    for item in observations:
        host, separator, url = item.partition("=")
        if not separator or not host or not url.startswith("https://"):
            raise HandoverError("gateway observation must be HOST=https://...")
        if host in observation_map:
            raise HandoverError(f"duplicate gateway observation for {host}")
        observation_map[host] = url

    class Observer:
        def activity(self, deployment: StaticDeploymentDetail) -> GatewayActivity:
            url = observation_map.get(urlsplit_host(deployment.api_url))
            if url is None:
                raise HandoverError(
                    f"no bounded gateway observation for {deployment.name}"
                )
            return client.gateway_activity(deployment.name, deployment.uid, url)

    if not execute:
        yield StaticHandover(client, observer=Observer() if observation_map else None)
        return
    lock_path = path.with_name(path.name + ".lock")
    descriptor = os.open(
        lock_path,
        os.O_CREAT | os.O_RDWR | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0),
        0o600,
    )
    try:
        info = os.fstat(descriptor)
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise HandoverError(
                "operation record lock must be private and service-account-owned"
            )
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise HandoverError(
                "another invocation holds this handover record"
            ) from None
        yield StaticHandover(client, observer=Observer() if observation_map else None)
    finally:
        os.close(descriptor)


def urlsplit_host(url: str) -> str:
    from urllib.parse import urlsplit

    host = urlsplit(url).hostname
    if host is None:
        raise HandoverError("StaticDeployment api_url has no network identity")
    return host.casefold()


def _print(record: object) -> None:
    print(json.dumps(record, indent=2, sort_keys=True, default=str))


@cli.command()
def status(
    ctx: typer.Context,
    expected_version: ExpectedVersion,
    deployment: Annotated[list[str], typer.Option()] = [],
) -> None:
    """Read current UIDs, weights, backing model, health and distributed activity."""
    client = cast(AdminClient, ctx.obj)
    rows = []
    for item in StaticHandover(client).snapshot(expected_version).deployments:
        if deployment and item.name not in deployment:
            continue
        rows.append(
            {
                "name": item.name,
                "uid": item.uid,
                "model": item.model_name,
                "cluster": item.cluster_name,
                "api_url": item.api_url,
                "health": item.health,
                "weight": item.router_params.weight,
                "max_backend_concurrency": item.router_params.max_backend_concurrency,
                "inflight": item.runtime.inflight,
            }
        )
    _print({"catalog_version": expected_version, "deployments": rows})


def _pairs(
    client: AdminClient,
    pairs: list[str],
    source: str | None,
    destination: str | None,
    all_models: bool,
) -> dict[str, str]:
    result: dict[str, str] = {}
    for pair in pairs:
        left, separator, right = pair.partition("=")
        if not separator or not left or not right:
            raise HandoverError("each --pair must be SOURCE=DESTINATION")
        if left in result:
            raise HandoverError("duplicate handover source")
        result[left] = right
    if source is None or destination is None:
        if result:
            return result
        raise HandoverError("provide --from and --to, or explicit --pair mappings")
    if result:
        raise HandoverError("do not mix --pair with --from/--to")
    if all_models:
        prefix = source.rstrip("/") + "/"
        for item in client.static_deployments():
            if item.name.startswith(prefix):
                result[item.name] = destination.rstrip("/") + item.name.removeprefix(
                    source
                )
    elif "/" in source:
        result[source] = destination
    else:
        raise HandoverError(
            "bare login groups require explicit --all-models and --from/--to"
        )
    return result


@cli.command("handover")
def handover_command(
    ctx: typer.Context,
    expected_version: ExpectedVersion,
    record: RecordPath,
    pairs: Annotated[list[str], typer.Option("--pair")] = [],
    source: Annotated[str | None, typer.Option("--from")] = None,
    destination: Annotated[str | None, typer.Option("--to")] = None,
    all_models: bool = False,
    execute: Execute = False,
    validation: Path | None = None,
    timeout_sec: Annotated[int, typer.Option(min=0, max=86400)] = 600,
    allow_zero_capacity: bool = False,
    gateway_metrics: ObservationURL = [],
) -> None:
    """Activate a destination, require public evidence, then atomically withdraw sources."""
    client = cast(AdminClient, ctx.obj)
    with _locked(client, record, execute, gateway_metrics) as controller:
        result = controller.handover(
            _pairs(client, pairs, source, destination, all_models),
            expected_version=expected_version,
            execute=execute,
            record_path=record,
            force_capacity=allow_zero_capacity,
            validation=validation,
            timeout_sec=timeout_sec,
        )
    _print(result.model_dump(mode="json"))


@cli.command()
def drain(
    ctx: typer.Context,
    deployment: str,
    expected_version: ExpectedVersion,
    record: RecordPath,
    destination: str | None = None,
    execute: Execute = False,
    timeout_sec: Annotated[int, typer.Option(min=0, max=86400)] = 600,
    allow_zero_capacity: bool = False,
    gateway_metrics: ObservationURL = [],
) -> None:
    """Withdraw one source and settle without killing streams or expiring requests."""
    client = cast(AdminClient, ctx.obj)
    with _locked(client, record, execute, gateway_metrics) as controller:
        result = controller.drain(
            deployment,
            destination=destination,
            expected_version=expected_version,
            execute=execute,
            record_path=record,
            force_capacity=allow_zero_capacity,
            timeout_sec=timeout_sec,
        )
    _print(result.model_dump(mode="json"))


@cli.command()
def resume(
    ctx: typer.Context,
    expected_version: ExpectedVersion,
    record: RecordPath,
    deployment: str | None = None,
    execute: Execute = False,
) -> None:
    """Restore previously recorded source weights; never assume every weight was one."""
    client = cast(AdminClient, ctx.obj)
    with _locked(client, record, execute, []) as controller:
        result = controller.resume(
            record, expected_version=expected_version, execute=execute
        )
    if deployment is not None and [p.source for p in result.pairs] != [deployment]:
        raise HandoverError(
            "resume record does not describe only the requested deployment"
        )
    _print(result.model_dump(mode="json"))
