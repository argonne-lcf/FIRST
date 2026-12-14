import difflib
import logging
import re
import sys
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any, Literal, get_args, get_origin

import httpx
import typer
from pydantic import BaseModel, ValidationError
from rich.console import Console
from rich.logging import RichHandler
from rich.padding import Padding
from rich.panel import Panel
from rich.pretty import Pretty, pretty_repr
from rich.table import Table
from rich.text import Text
from typer import Typer
from yaml import safe_dump_all, safe_load_all

from alcf_ai.cli import _print_error
from first_common.errors import FirstError, InvalidSpecError
from first_common.schema.resources import (
    ConfigVersion,
    ResourceChangePlan,
    ResourceManifest,
)

from .catalog_cli import (
    access_groups_cli,
    clusters_cli,
    deployments_cli,
    models_cli,
)
from .client import DEFAULT_BASE_URL, AdminClient
from .handover_cli import cli as handover_cli

logger = logging.getLogger(__name__)
console = Console(stderr=True)

cli = Typer(no_args_is_help=True)
cli.add_typer(handover_cli, name="handover")

for _name, _sub, _help in [
    ("models", models_cli, "Inspect Models in full"),
    ("deployments", deployments_cli, "Inspect deployments and their replicas"),
    ("clusters", clusters_cli, "Inspect clusters and their pilot jobs"),
    ("access-groups", access_groups_cli, "Inspect AccessGroups"),
]:
    cli.add_typer(_sub, name=_name, help=_help)


@cli.callback()
def _root(
    ctx: typer.Context,
    base_url: str | None = DEFAULT_BASE_URL,
    log_level: str = "INFO",
) -> None:
    """
    Inference Gateway CLI
    """
    logging.basicConfig(
        level=log_level,
        format="%(name)s:%(lineno)d %(message)s",
        handlers=[RichHandler(console=console)],
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    client = AdminClient(base_url)
    ctx.obj = client
    logger.debug(f"Using client: {client.base_url}")


def format_validation_error(
    file: str | Path, kind: str, name: str, exc: ValidationError
) -> str:
    errors = []

    for err in exc.errors(include_url=False):
        location = ".".join(str(l) for l in err["loc"])
        message = err["msg"]
        errors.append(f" - {location}: {message}")

    return f"In {file} ({kind}.{name}):\n{'\n'.join(errors)}\n"


PARTIAL_EXPORT_MARKER = "# first-admin: partial export"


def _spec_files(spec_path: Path) -> list[Path]:
    if not spec_path.exists():
        raise InvalidSpecError(f"Spec path {spec_path} does not exist.")
    if spec_path.is_file():
        return [spec_path]
    return sorted(
        f for ext in ("yml", "yaml") for f in spec_path.rglob(f"*.{ext}") if f.is_file()
    )


def load_resources_from_yaml(spec_dir: Path | str) -> list[ResourceManifest]:
    resources = []
    errors = []

    for file in _spec_files(Path(spec_dir)):
        with file.open("r") as fp:
            try:
                raw_docs = list(safe_load_all(fp))
            except Exception as e:
                raise InvalidSpecError(f"Failed to load YAML {file}: {e}") from None

        for raw in raw_docs:
            if not raw:
                continue
            try:
                resource = ResourceManifest.model_validate(raw, extra="forbid")
            except ValidationError as exc:
                errors.append(
                    format_validation_error(file, raw.get("kind"), raw.get("name"), exc)
                )
            else:
                resources.append(resource)

    if errors:
        raise InvalidSpecError(
            "One or more resource specs were invalid.\n\n" + "\n".join(errors)
        )

    if not resources:
        logger.warning(f"No resources found in {spec_dir}")

    return resources


def _partial_exports(spec_dir: Path | str) -> list[Path]:
    """Files in SPEC that `export` wrote from a filtered (partial) catalog."""
    partial = []
    for file in _spec_files(Path(spec_dir)):
        with file.open("r") as fp:
            if any(line.startswith(PARTIAL_EXPORT_MARKER) for line in fp):
                partial.append(file)
    return partial


def load_spec_for_plan(spec: Path, prune: bool) -> list[ResourceManifest]:
    """
    Load SPEC for `plan`/`apply`, refusing a --prune that would delete live
    resources only because SPEC is empty or is a partial export.
    """
    resources = load_resources_from_yaml(spec)
    if not prune:
        return resources
    if not resources:
        raise InvalidSpecError(
            f"No resources found in {spec}; with --prune that would delete the "
            "entire live catalog. Check the path, or pass --no-prune."
        )
    if partial := _partial_exports(spec):
        files = ", ".join(str(f) for f in partial)
        raise InvalidSpecError(
            f"{files} is a partial export (filtered by pattern); with --prune "
            "everything not in it would be deleted. Pass --no-prune to add or "
            "update only these resources."
        )
    return resources


@dataclass
class _ChangeLabels:
    title: str
    no_changes_message: str
    add_summary: str  # "{n} to add" or "{n} added"
    update_summary: str
    delete_summary: str
    add_section: str  # "Resources to add" or "Added resources"
    update_section: str
    delete_section: str


PLAN_LABELS = _ChangeLabels(
    title="Plan",
    no_changes_message="[bold green]No changes.[/] Infrastructure is up-to-date.",
    add_summary="to add",
    update_summary="to update",
    delete_summary="to delete",
    add_section="Resources to add",
    update_section="Resources to update",
    delete_section="Resources to delete",
)

AUDIT_LABELS = _ChangeLabels(
    title="Changes",
    no_changes_message="[bold green]No changes recorded.[/]",
    add_summary="added",
    update_summary="updated",
    delete_summary="deleted",
    add_section="Added resources",
    update_section="Updated resources",
    delete_section="Deleted resources",
)


def _flatten_changes(
    old: Any, new: Any, prefix: str = ""
) -> list[tuple[str, Any, Any]]:
    """
    Recursively diff two JSON-like values, returning only the leaf paths that
    actually differ as ``(dotted_path, old_leaf, new_leaf)`` tuples.

    Nested dicts are descended into so that reordered-but-equal sub-objects and
    unchanged sibling keys produce no output. Lists and scalars are compared
    whole (a changed list is reported as a single leaf change).
    """
    if old == new:
        return []

    if isinstance(old, dict) and isinstance(new, dict):
        changes: list[tuple[str, Any, Any]] = []
        for key in dict.fromkeys([*old, *new]):  # preserve order, dedup
            path = f"{prefix}.{key}" if prefix else str(key)
            if key not in old:
                changes.append((path, _MISSING, new[key]))
            elif key not in new:
                changes.append((path, old[key], _MISSING))
            else:
                changes.extend(_flatten_changes(old[key], new[key], path))
        return changes

    return [(prefix, old, new)]


class _Missing:
    def __repr__(self) -> str:
        return "(absent)"


_MISSING = _Missing()

_WORD_RE = re.compile(r"\s+|\S+")


def _tokenize(text: str) -> list[str]:
    """Split into words and whitespace runs, keeping newlines visible."""
    return _WORD_RE.findall(text)


def _word_diff(old: str, new: str) -> Text:
    """Render a git-``--color-words``-style inline diff of two text blobs."""
    old_toks = _tokenize(old)
    new_toks = _tokenize(new)
    result = Text()
    matcher = difflib.SequenceMatcher(a=old_toks, b=new_toks, autojunk=False)
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag == "equal":
            result.append("".join(old_toks[i1:i2]), style="dim")
        else:
            if i1 != i2:
                result.append("".join(old_toks[i1:i2]), style="red strike")
            if j1 != j2:
                result.append("".join(new_toks[j1:j2]), style="green")
    return result


def _render_leaf_change(console: Console, path: str, old: Any, new: Any) -> None:
    """Print a single changed leaf, choosing an appropriate diff style."""
    is_multiline = (isinstance(old, str) and "\n" in old) or (
        isinstance(new, str) and "\n" in new
    )

    if is_multiline:
        console.print(f"        [bold]{path}[/]:")
        body = _word_diff(
            old if isinstance(old, str) else "",
            new if isinstance(new, str) else "",
        )
        console.print(Padding(body, (0, 0, 0, 12)))
        return

    line = Text()
    line.append("        ")
    line.append(f"{path}: ", style="bold")
    line.append(repr(old), style="red strike")
    line.append(" → ", style="dim")
    line.append(repr(new), style="green")
    console.print(line)


def print_plan(plan: ResourceChangePlan, labels: _ChangeLabels = PLAN_LABELS) -> None:
    """Print a terraform-plan-inspired summary of *plan* to *console*."""
    console = Console()

    n_add = len(plan.to_add)
    n_upd = len(plan.to_update)
    n_del = len(plan.to_delete)
    n_nop = len(plan.no_change)

    # No changes
    if n_add == 0 and n_upd == 0 and n_del == 0:
        console.print()
        console.print(
            Panel(
                labels.no_changes_message,
                title=labels.title,
                border_style="green",
            )
        )
        console.print(f"  [dim]{n_nop} unchanged[/]")
        console.print()
        return

    # Summary Banner
    parts: list[str] = []
    if n_add:
        parts.append(f"[bold green]+{n_add} {labels.add_summary}[/]")
    if n_upd:
        parts.append(f"[bold yellow]~{n_upd} {labels.update_summary}[/]")
    if n_del:
        parts.append(f"[bold red]-{n_del} {labels.delete_summary}[/]")
    if n_nop:
        parts.append(f"[dim]{n_nop} unchanged[/]")

    console.print()
    console.print(
        Panel(", ".join(parts), title=f"{labels.title} summary", border_style="bold")
    )

    # Additions
    if plan.to_add:
        console.print()
        console.print(f"[bold green]  + {labels.add_section}[/]")
        console.print()
        for res in plan.to_add:
            rid = f"{res.kind}.{res.name}"
            console.print(f"    [green]+[/] [bold]{rid}[/]")
            for field, value in res.model_dump(mode="json")["spec"].items():
                rendered = pretty_repr(value)
                lines = rendered.splitlines()
                # first line: "+ field = value_start"
                console.print(f"        [green]+[/] {field} = {lines[0]}")
                # continuation lines: align under the value
                pad = " " * (len(field) + 13)  # 8 spaces + "+ " + field + " = "
                for cont in lines[1:]:
                    console.print(f"{pad}{cont}")

    # Updates
    if plan.to_update:
        console.print()
        console.print(f"[bold yellow]  ~ {labels.update_section}[/]")
        console.print()
        for patch in plan.to_update:
            rid = f"{patch.kind}.{patch.name}"
            console.print(f"    [yellow]~[/] [bold]{rid}[/]")
            for field, change in patch.patch.items():
                leaves = _flatten_changes(change.old, change.new, field)
                for path, old, new in leaves:
                    _render_leaf_change(console, path, old, new)

    # Deletes
    if plan.to_delete:
        console.print()
        console.print(f"[bold red]  - {labels.delete_section}[/]")
        console.print()
        for r in plan.to_delete:
            rid = f"{r.kind}.{r.name}"
            console.print(f"    [red]-[/] [bold]{rid}[/]")

    console.print()


def _restore_tags(value: Any, dumped: Any) -> None:
    """Put back the single-value Literal fields `exclude_defaults` dropped.

    Such a field carries nothing but a union's tag (e.g. `method: "pals"`), and
    a discriminated union cannot be loaded without it.
    """
    if isinstance(value, BaseModel) and isinstance(dumped, dict):
        for name, field in type(value).model_fields.items():
            attr = getattr(value, name)
            if (
                name not in dumped
                and get_origin(field.annotation) is Literal
                and len(get_args(field.annotation)) == 1
            ):
                dumped[name] = attr
            elif name in dumped:
                _restore_tags(attr, dumped[name])
    elif isinstance(value, (list, tuple)) and isinstance(dumped, list):
        for v, d in zip(value, dumped):
            _restore_tags(v, d)
    elif isinstance(value, dict) and isinstance(dumped, dict):
        for k, d in dumped.items():
            if k in value:
                _restore_tags(value[k], d)


def manifests_yaml(resources: list[ResourceManifest]) -> str:
    """Manifests as `load_resources_from_yaml` reads them, defaults omitted
    except the tags of discriminated unions."""
    docs = []
    for r in resources:
        doc = r.model_dump(mode="json", exclude_defaults=True)
        _restore_tags(r, doc)
        docs.append(doc)
    return safe_dump_all(docs, sort_keys=False)


PruneFlag = typer.Option(
    True,
    "--prune/--no-prune",
    help="--prune: SPEC is the complete catalog; live resources missing from it "
    "are deleted. --no-prune: only add or update what SPEC contains.",
)


@cli.command()
def export(
    ctx: typer.Context,
    patterns: list[str] = typer.Argument(
        None,
        metavar="[PATTERN]...",
        help="Only resources whose name or Kind.name matches a glob.",
    ),
) -> None:
    """
    Print the live catalog as YAML manifests (fields at their defaults omitted).
    """
    client: AdminClient = ctx.obj
    live = client.manifests()
    resources = [
        r
        for r in live.resources
        if not patterns
        or any(
            fnmatchcase(r.name, p) or fnmatchcase(f"{r.kind}.{r.name}", p)
            for p in patterns
        )
    ]
    print(f"# ConfigVersion {live.config_version}")
    if patterns:
        print(
            f"{PARTIAL_EXPORT_MARKER} of {' '.join(patterns)}; "
            "plan/apply it with --no-prune"
        )
    print(manifests_yaml(resources), end="")


@cli.command()
def plan(ctx: typer.Context, spec: Path, prune: bool = PruneFlag) -> None:
    """
    Compare manifests to current state to review planned changes.
    """
    client: AdminClient = ctx.obj
    resources = load_spec_for_plan(spec, prune)
    result = client.plan(resources, prune)
    print_plan(result)


@cli.command()
def apply(ctx: typer.Context, spec: Path, prune: bool = PruneFlag) -> None:
    """
    Apply manifests to current state.
    """
    client: AdminClient = ctx.obj
    console = Console()
    resources = load_spec_for_plan(spec, prune)
    plan = client.plan(resources, prune)
    print_plan(plan)

    if not (plan.to_add or plan.to_update or plan.to_delete):
        return

    if not typer.confirm("Apply these changes?"):
        return

    result = client.apply(resources, plan, prune)
    if result:
        console.print(
            f"\n[bold green]Applied ConfigVersion {result.uid} successfully.\n"
        )
    else:
        console.print("\nUnexpectedly, there was no ConfigVersion change.")


def print_config_version(version: ConfigVersion) -> None:
    """Print the details of a ConfigVersion, reusing the plan rendering."""
    console = Console()
    console.print()
    console.print(
        Panel(
            f"[bold]ConfigVersion {version.uid}[/]\n"
            f"applied_at: {version.applied_at.isoformat()}\n"
            f"applied_by: {version.applied_by}",
            title="ConfigVersion",
            border_style="bold",
        )
    )

    plan = ResourceChangePlan.model_validate(
        {**version.changes, "previous_version": version.uid - 1}
    )
    print_plan(plan, labels=AUDIT_LABELS)


@cli.command(name="audit")
def list_config_versions(ctx: typer.Context) -> None:
    """List all ConfigVersions (without the full changes payload)."""
    client: AdminClient = ctx.obj
    console = Console()
    versions = client.list_config_versions()

    table = Table(title="ConfigVersions")
    table.add_column("UID", justify="right", style="bold")
    table.add_column("Applied at")
    table.add_column("Applied by")

    for v in sorted(versions, key=lambda v: v.uid):
        table.add_row(str(v.uid), v.applied_at.isoformat(), v.applied_by)

    console.print(table)


@cli.command(name="audit-detail")
def get_config_version(ctx: typer.Context, uid: int) -> None:
    """Show the details of a single ConfigVersion, including its changes."""
    client: AdminClient = ctx.obj
    version = client.get_config_version(uid)
    print_config_version(version)


@cli.command(name="reconcile-reset")
def reconcile_reset(ctx: typer.Context, resource: str) -> None:
    """Reset reconcile backoff state for a resource (e.g. 'PilotJob.my-job')"""
    client: AdminClient = ctx.obj
    client.reconcile_reset(resource)
    Console().print(f"[bold green]Reconcile state reset for {resource}.[/]")


@cli.command()
def set_desired_replicas(
    ctx: typer.Context,
    deployment_names: list[str] = typer.Argument(
        help="PilotDeployment names; '-' reads names (one per line) from stdin."
    ),
    num_replicas: int = typer.Argument(),
) -> None:
    """
    Manually scale one or more PilotDeployments.

    Scale a group at once by piping names from alcf-ai:

        first-admin deployments ls -q 'sophia/amsc-d3/*' | first-admin set-desired-replicas - 0
    """
    client: AdminClient = ctx.obj
    names = [
        line.strip()
        for name in deployment_names
        for line in (sys.stdin if name == "-" else [name])
        if line.strip()
    ]
    if not names:
        raise typer.BadParameter("No deployment names given.")
    out = Console()
    if len(names) == 1:
        deployment = client.set_desired_pilot_deployment_replicas(
            names[0], num_replicas
        )
        out.print(Pretty(deployment.model_dump(mode="json")))
        return
    failed = False
    for name in names:
        try:
            client.set_desired_pilot_deployment_replicas(name, num_replicas)
        except FirstError as exc:
            failed = True
            out.print(f"[red]✗[/] {name}: {exc}")
        else:
            out.print(f"[green]✓[/] {name} → {num_replicas}")
    if failed:
        raise typer.Exit(1)


def main() -> None:
    try:
        cli()
    except FirstError as exc:
        _print_error(f"Error ({exc.status_code})", str(exc), info=exc.info or None)
        sys.exit(1)
    except httpx.HTTPError as exc:
        _print_error("HTTP Error", f"{type(exc).__name__}: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
