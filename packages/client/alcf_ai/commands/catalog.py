"""
Catalog commands: models, deployments, clusters, access-groups, as the
gateway's public views.  `first-admin` has the operator equivalents.
"""

from fnmatch import fnmatchcase
from typing import Annotated, Any, Iterable

import typer
from rich import box
from rich.markup import escape
from rich.table import Table

from first_common.errors import NotFound
from first_common.schema.resources.read import (
    ModelPublic,
    PilotDeploymentPublic,
    PilotDeploymentPublicDetail,
    StaticDeploymentPublic,
)
from first_common.schema.types import (
    HealthCheckResult,
    PilotDeploymentState,
    UsageLimits,
)

from ..inference import LLM_ENDPOINTS, StartupStatus
from ._shared import (
    CHAT_ENDPOINTS,
    JsonFlag,
    console,
    countdown,
    endpoint_list,
    err_console,
    fmt_context,
    fmt_int,
    fmt_seconds,
    get_client,
    is_chat_model,
    is_piped,
    model_for,
    model_state,
    print_json,
    print_table,
    styled_state,
)

models_cli = typer.Typer(no_args_is_help=True)
deployments_cli = typer.Typer(no_args_is_help=True)
clusters_cli = typer.Typer(no_args_is_help=True)
access_groups_cli = typer.Typer(no_args_is_help=True)


# --- models -------------------------------------------------------------------------


Deployment = PilotDeploymentPublic | StaticDeploymentPublic

_STATE_ORDER = {"ready": 0, "starting": 1, "offline": 2}
_READY_STATES = {
    PilotDeploymentState.healthy,
    PilotDeploymentState.degraded,
    HealthCheckResult.healthy,
}
# States a request cannot start a deployment from.
_STUCK_STATES = {
    PilotDeploymentState.failed,
    PilotDeploymentState.halted,
    HealthCheckResult.unhealthy,
    HealthCheckResult.unknown,
}


def _table(title: str) -> Table:
    return Table(
        title=title,
        title_justify="left",
        title_style="bold",
        box=box.SIMPLE_HEAD,
        show_edge=False,
        pad_edge=False,
    )


def _name_column(table: Table, header: str, names: Iterable[str]) -> None:
    """Names are copied into other commands: never wrap or truncate them."""
    width = max((len(n) for n in names), default=0)
    table.add_column(header, style="bold", no_wrap=True, min_width=width)


def _facts() -> Table:
    facts = Table(show_header=False, box=None, pad_edge=False)
    facts.add_column(style="bold", no_wrap=True)
    facts.add_column(overflow="fold")
    return facts


def _deployments(model: ModelPublic) -> list[Deployment]:
    return [*model.pilot_deployments, *model.static_deployments]


def _raw_state(d: Deployment) -> PilotDeploymentState | HealthCheckResult:
    return d.health if isinstance(d, StaticDeploymentPublic) else d.state


def _deployment_state(d: Deployment) -> str:
    """One vocabulary for both kinds of deployment, matching the Model's."""
    state = _raw_state(d)
    if state in _READY_STATES:
        return "ready"
    if state in _STUCK_STATES:
        return "unavailable"
    if state == PilotDeploymentState.awaiting_capacity:
        return "starting"
    return str(state.value)


def _model_state(m: ModelPublic) -> str:
    """The Model's state; ``unavailable`` when a request could not start it."""
    state = model_state(m)
    if state in ("offline", "unknown") and all(
        _raw_state(d) in _STUCK_STATES for d in _deployments(m)
    ):
        return "unavailable"
    return state


def _clusters(m: ModelPublic) -> str:
    """Clusters serving the Model now, else (dimmed) those that could."""
    deployments = _deployments(m)
    ready = {d.cluster_name for d in deployments if _raw_state(d) in _READY_STATES}
    if ready:
        return ", ".join(sorted(ready))
    return f"[dim]{', '.join(sorted({d.cluster_name for d in deployments})) or '—'}[/]"


def _supported(capabilities: dict[str, Any], key: str) -> bool:
    value = capabilities.get(key)
    return bool(value.get("supported")) if isinstance(value, dict) else False


def _features(m: ModelPublic) -> str:
    """What sets this Model apart: tools, reasoning, and non-text input."""
    names = [
        label
        for key, label in (("tool_calling", "tools"), ("reasoning", "reasoning"))
        if _supported(m.capabilities, key)
    ]
    modalities = m.capabilities.get("input_modalities") or []
    return ", ".join([*names, *(str(i) for i in modalities if i != "text")]) or "—"


def _print_maintenance(notices: dict[str, str]) -> None:
    for cluster, notice in sorted(notices.items()):
        console.print(
            f"[yellow]Maintenance on {cluster}:[/] {escape(notice)}", highlight=False
        )


@models_cli.command("ls")
def models_ls(
    ctx: typer.Context,
    endpoint: Annotated[
        str | None,
        typer.Option("--endpoint", "-e", help="Only models supporting this endpoint."),
    ] = None,
    as_json: bool = JsonFlag,
) -> None:
    """List the Models you can use, with their endpoints and live state."""
    models = get_client(ctx).catalog.models()
    if endpoint:
        endpoint = endpoint.strip("/")
        models = [m for m in models if endpoint in m.supported_endpoints]
    if as_json:
        print_json(models)
        return

    if not models:
        err_console.print("No models match.")
        return

    models.sort(key=lambda m: (_STATE_ORDER.get(_model_state(m), 3), m.name.lower()))
    chat = [m for m in models if is_chat_model(m)]
    other = [m for m in models if not is_chat_model(m)]
    states = {_model_state(m) for m in models}

    if chat:
        # Nearly every chat Model serves all three APIs: name only exceptions.
        partial = any(
            not set(CHAT_ENDPOINTS) <= set(m.supported_endpoints) for m in chat
        )
        # Features are the first thing to give up in a narrow terminal.
        names = [m.name for m in chat]
        features = is_piped() or console.width >= max(map(len, names)) + 60
        table = _table("Chat models")
        _name_column(table, "Model", names)
        table.add_column("Status", no_wrap=True)
        table.add_column("Context", justify="right", no_wrap=True)
        if features:
            table.add_column("Features")
        if partial:
            table.add_column("APIs")
        table.add_column("Clusters")
        for m in chat:
            row = [m.name, styled_state(_model_state(m)), fmt_context(m.max_model_len)]
            if features:
                row.append(_features(m))
            if partial:
                row.append(endpoint_list(m.supported_endpoints))
            table.add_row(*row, _clusters(m))
        print_table(table)
        console.print()
    if other:
        table = _table("Embedding and task models")
        _name_column(table, "Model", (m.name for m in other))
        table.add_column("Status", no_wrap=True)
        table.add_column("Endpoint")
        table.add_column("Clusters")
        for m in other:
            table.add_row(
                m.name,
                styled_state(_model_state(m)),
                endpoint_list(m.supported_endpoints),
                _clusters(m),
            )
        print_table(table)
        console.print()

    _print_maintenance({c: n for m in models for c, n in m.maintenance_notices.items()})
    if "offline" in states:
        console.print(
            "[dim]offline: not running now; most start on demand when you send a "
            "request[/]"
        )
    if "unavailable" in states:
        console.print("[dim]unavailable: not running, and a request cannot start it[/]")
    console.print("[dim]Limits and details: alcf-ai models get MODEL[/]")


def _limits(limits: UsageLimits) -> str:
    """The caller's limits; the gateway treats a zero rate as "no limit"."""
    parts = [f"{limits.max_user_concurrency} concurrent requests"]
    if limits.rpm:
        parts.append(f"{fmt_int(limits.rpm)} requests/min")
    if limits.tpm:
        parts.append(f"{fmt_int(limits.tpm)} tokens/min")
    if not limits.rpm and not limits.tpm:
        parts.append("no request or token rate limit")
    else:
        if not limits.rpm:
            parts.append("no request rate limit")
        if not limits.tpm:
            parts.append("no token rate limit")
    return " · ".join(parts)


@models_cli.command("get")
def models_get(ctx: typer.Context, name: str, as_json: bool = JsonFlag) -> None:
    """Show one Model in detail: endpoints, limits, capabilities, deployments."""
    m = get_client(ctx).catalog.get_model(name)
    if as_json:
        print_json(m)
        return

    caps = m.capabilities
    title = m.name + (f" [dim]({m.display_name})[/]" if m.display_name else "")
    console.print(f"[bold]{title}[/]", highlight=False)
    facts = _facts()
    facts.add_row("Status", styled_state(_model_state(m)))
    facts.add_row("Your limits", _limits(m.limits))
    if m.aliases:
        facts.add_row("Also known as", ", ".join(m.aliases))
    facts.add_row("Endpoints", ", ".join(m.supported_endpoints) or "—")
    if m.max_model_len is not None:
        facts.add_row("Context", f"{fmt_int(m.max_model_len)} tokens")
    if modalities := caps.get("input_modalities"):
        facts.add_row("Input", ", ".join(map(str, modalities)))
    if is_chat_model(m) and caps:
        facts.add_row(
            "Tool calling", "yes" if _supported(caps, "tool_calling") else "no"
        )
        facts.add_row("Reasoning", _reasoning(caps))
    if m.access_group_name != "public":
        facts.add_row("Access group", m.access_group_name)
    console.print(facts)

    if deployments := _deployments(m):
        console.print()
        table = _table("Deployments")
        _name_column(table, "Name", (d.name for d in deployments))
        table.add_column("Status", no_wrap=True)
        table.add_column("Usual startup", justify="right", no_wrap=True)
        for d in deployments:
            table.add_row(d.name, styled_state(_deployment_state(d)), _usual_startup(d))
        print_table(table)
    _print_maintenance(m.maintenance_notices)
    if is_chat_model(m):
        console.print()
        console.print(f'[dim]Try it: alcf-ai chat -m {m.name} "Hello!"[/]')


def _reasoning(capabilities: dict[str, Any]) -> str:
    if not _supported(capabilities, "reasoning"):
        return "no"
    reasoning = capabilities["reasoning"]
    if not (levels := reasoning.get("effort_levels")):
        return "yes"
    default = reasoning.get("default_effort")
    suffix = f" (default: {default})" if default else ""
    return f"effort {', '.join(map(str, levels))}{suffix}"


def _usual_startup(d: Deployment) -> str:
    """How long a cold start takes; static deployments never cold-start."""
    if isinstance(d, StaticDeploymentPublic):
        return "always on"
    return fmt_seconds(d.last_startup_sec)


@models_cli.command("warmup")
def models_warmup(
    ctx: typer.Context,
    name: Annotated[
        str | None, typer.Argument(help="Model name (optional with -d).")
    ] = None,
    endpoint: Annotated[
        str | None,
        typer.Option("--endpoint", "-e", help="Endpoint to probe (default: auto)."),
    ] = None,
    deployment: Annotated[
        str | None,
        typer.Option("--deployment", "-d", help="Pin the request to one deployment."),
    ] = None,
    timeout: Annotated[
        float, typer.Option("--timeout", help="Give up after this many seconds.")
    ] = 1800,
) -> None:
    """
    Request a cold start for a Model and wait until it is ready.

    Sends a minimal request, which registers demand with the autoscaler, then
    keeps polling and shows the gateway's startup ETA until a request succeeds.
    """
    client = get_client(ctx)
    name = model_for(ctx, name, deployment)
    if endpoint is None:
        supported = client.catalog.get_model(name).supported_endpoints
        if not any(e in LLM_ENDPOINTS for e in supported):
            raise typer.BadParameter(
                f"{name} serves only {', '.join(supported) or 'no endpoint'}, which has "
                "no generic warmup request. It starts on demand when you use it.",
                param_hint="NAME",
            )
    api = client.deployment(deployment) if deployment else client.inference
    last: list[StartupStatus] = []

    with err_console.status(f"Requesting [bold]{name}[/]…") as live:

        def on_status(status: StartupStatus) -> None:
            last.append(status)

        def sleep(delay: float) -> None:
            countdown(live, name, last[-1], delay)

        elapsed = api.warmup(
            name, endpoint=endpoint, timeout=timeout, on_status=on_status, sleep=sleep
        )

    console.print(f"[bold green]{name}[/] is ready [dim](waited {elapsed:.0f}s)[/]")


# --- deployments -------------------------------------------------------------------


@deployments_cli.command("ls")
def deployments_ls(
    ctx: typer.Context,
    patterns: Annotated[
        list[str] | None,
        typer.Argument(
            help="Only deployments whose name matches one of these globs "
            "(e.g. 'sophia/amsc-d3/*')."
        ),
    ] = None,
    model: Annotated[
        str | None, typer.Option("--model", "-m", help="Only this Model's deployments.")
    ] = None,
    names_only: Annotated[
        bool,
        typer.Option(
            "--names", "-q", help="Print only deployment names, one per line."
        ),
    ] = False,
    as_json: bool = JsonFlag,
) -> None:
    """
    List where each model runs, with its live status.

    Pass a name to `chat -d` or `agent run -d` to pin requests to it.
    Print bare names with -q to feed other commands.
    """
    catalog = get_client(ctx).catalog
    pilots = catalog.pilot_deployments()
    statics = catalog.static_deployments()
    if model:
        model = catalog.get_model(model).name  # accept an alias
        pilots = [d for d in pilots if d.model_name == model]
        statics = [d for d in statics if d.model_name == model]
    if patterns:
        pilots = [d for d in pilots if any(fnmatchcase(d.name, p) for p in patterns)]
        statics = [d for d in statics if any(fnmatchcase(d.name, p) for p in patterns)]
    pilots.sort(key=lambda d: d.name)
    statics.sort(key=lambda d: d.name)
    names = [d.name for d in pilots] + [d.name for d in statics]
    if names_only:
        print("\n".join(names))
        return
    if as_json:
        print_json([*pilots, *statics])
        return

    deployments: list[Deployment] = [*pilots, *statics]
    if not deployments:
        err_console.print("No deployments match.")
        return
    deployments.sort(key=lambda d: d.name)

    table = _table("Deployments")
    _name_column(table, "Name", (d.name for d in deployments))
    table.add_column("Status", no_wrap=True)
    table.add_column("Usual startup", justify="right")
    table.add_column("Model, if named differently", overflow="fold")
    for d in deployments:
        same = d.name == f"{d.cluster_name}/{d.model_name}"
        table.add_row(
            d.name,
            styled_state(_deployment_state(d)),
            _usual_startup(d),
            "" if same else d.model_name,
        )
    print_table(table)


def _print_deployment(d: Deployment) -> None:
    console.print(f"[bold]{d.name}[/]", highlight=False)
    facts = _facts()
    facts.add_row("Status", styled_state(_deployment_state(d)))
    facts.add_row("Model", d.model_name)
    facts.add_row("Cluster", d.cluster_name)
    if isinstance(d, PilotDeploymentPublicDetail) and d.replica_counts:
        counts = d.replica_counts.items()
        facts.add_row(
            "Replicas", ", ".join(f"{n} {styled_state(s.value)}" for s, n in counts)
        )
    facts.add_row("Usual startup", _usual_startup(d))
    console.print(facts)


@deployments_cli.command("get")
def deployments_get(ctx: typer.Context, name: str, as_json: bool = JsonFlag) -> None:
    """Show one deployment (pilot deployments include their replica counts)."""
    catalog = get_client(ctx).catalog
    detail: PilotDeploymentPublicDetail | StaticDeploymentPublic
    try:
        detail = catalog.get_pilot_deployment(name)
    except NotFound:
        static = next((d for d in catalog.static_deployments() if d.name == name), None)
        if static is None:
            raise NotFound(f"Deployment {name!r} not found (or not visible to you).")
        detail = static

    if as_json:
        print_json(detail)
    else:
        _print_deployment(detail)


# --- clusters ----------------------------------------------------------------------


@clusters_cli.command("ls")
def clusters_ls(ctx: typer.Context, as_json: bool = JsonFlag) -> None:
    """List all Clusters with their health and maintenance notice."""
    clusters = get_client(ctx).catalog.clusters()
    if as_json:
        print_json(clusters)
        return

    table = _table("Clusters")
    table.add_column("Name", style="bold")
    table.add_column("Health")
    for c in sorted(clusters, key=lambda c: c.name):
        table.add_row(c.name, styled_state(c.health.value))
    print_table(table)
    _print_maintenance(
        {c.name: c.maintenance_notice for c in clusters if c.maintenance_notice}
    )


# --- access groups -----------------------------------------------------------------


@access_groups_cli.command("ls")
def access_groups_ls(ctx: typer.Context, as_json: bool = JsonFlag) -> None:
    """List your access groups and the models each one grants."""
    catalog = get_client(ctx).catalog
    groups = catalog.access_groups()
    if as_json:
        print_json(groups)
        return

    models = catalog.models()
    table = _table("Access groups")
    table.add_column("Name", style="bold", overflow="fold")
    table.add_column("Models")
    for g in groups:
        names = sorted(m.name for m in models if m.access_group_name == g.name)
        few = ", ".join(names) if len(names) <= 5 else f"{len(names)} models"
        table.add_row(g.name, few or "—")
    print_table(table)
