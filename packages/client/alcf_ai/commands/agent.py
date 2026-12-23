import os
import subprocess
from pathlib import Path
from typing import Annotated, Literal

import typer
from alcf_tokens.auth import get_access_token
from click.core import ParameterSource

from first_common.errors import NotFound

from ..agent import (
    _AUTO_APPROVE_OVERWRITES,
    AGENT_ENDPOINTS,
    OPENCODE_PROVIDER_KEY,
    PROVIDER_KEY,
    Agent,
    AgentModel,
    ConfigLoadError,
    _codex_profile_path,
    aider_environment,
    claude_environment,
    claude_profile_path,
    codex_launch,
    codex_launch_catalog,
    codex_version,
    configure_claude,
    configure_codex,
    configure_opencode,
    configure_pi,
    legacy_codex_profiles,
    opencode_environment,
    require_codex_profile_version,
    select_models,
    token_helper_command,
    validate_provider_id,
    warn_if_legacy,
)
from ..client import INFERENCE_SERVICE
from ._shared import (
    console,
    default_model_name,
    err_console,
    fmt_int,
    get_client,
    model_for,
)

cli = typer.Typer(no_args_is_help=True)


LaunchAgent = Literal["claude", "opencode", "codex", "aider"]


def _is_default_parameter(ctx: typer.Context, name: str) -> bool:
    """Compare across Typer's vendored and Click's external ParameterSource enums."""
    source = ctx.get_parameter_source(name)
    return source is None or source.name == ParameterSource.DEFAULT.name


def _raise_removed_default_cluster() -> None:
    raise typer.BadParameter(
        "removed in alcf-ai 1.0. The gateway now chooses the cluster; to pin "
        "one, use --deployment (see `alcf-ai deployments ls`)",
        param_hint="--default-cluster",
    )


def _reject_removed_options(args: list[str]) -> None:
    """Unknown options are forwarded to the agent, so catch 0.x ones here."""
    if any(a.split("=")[0] == "--default-cluster" for a in args):
        _raise_removed_default_cluster()


def _reject_default_cluster_option(value: str | None) -> str | None:
    """Reject eagerly, before Click validates the required agent argument."""
    if value is not None:
        _raise_removed_default_cluster()
    return value


def _launch_model(ctx: typer.Context, agent: LaunchAgent, model: str) -> AgentModel:
    client = get_client(ctx)
    endpoints = AGENT_ENDPOINTS[agent]
    try:
        selected = select_models(client.catalog.models(), [model], endpoints)
    except ValueError as err:
        raise typer.BadParameter(str(err), param_hint="--default-model") from err
    if not selected:
        raise typer.BadParameter(
            f"{model!r} does not serve {' or '.join(sorted(endpoints))}",
            param_hint="--default-model",
        )
    return selected[0]


@cli.command(
    context_settings={
        "allow_extra_args": True,
        "ignore_unknown_options": True,
    }
)
def run(
    ctx: typer.Context,
    agent: Annotated[LaunchAgent, typer.Argument(help="Which coding agent to run.")],
    model: Annotated[
        str | None,
        typer.Option(
            "--default-model",
            "-m",
            help="Model for the agent (default: $ALCF_AI_MODEL or nemochonk-flash)",
        ),
    ] = None,
    provider_id: Annotated[
        str | None,
        typer.Option(
            "--provider-id",
            help="Exact provider ID for generated OpenCode or Codex configuration",
        ),
    ] = None,
    profile: Annotated[
        str | None,
        typer.Option(
            "--profile",
            help="Load a Claude or Codex settings profile instead of one-off overrides",
        ),
    ] = None,
    deployment: Annotated[
        str | None,
        typer.Option(
            "--deployment",
            "-d",
            help="Pin the agent to one deployment (see `alcf-ai deployments ls`) "
            "instead of letting the gateway choose",
        ),
    ] = None,
    _default_cluster: Annotated[
        str | None,
        typer.Option(
            "--default-cluster",
            callback=_reject_default_cluster_option,
            hidden=True,
            is_eager=True,
        ),
    ] = None,
) -> None:
    """Run an agent with ALCF configuration, without editing config files.

    Additional arguments after ``--`` are forwarded to the agent.
    """
    _reject_removed_options(ctx.args)
    if agent not in ("opencode", "codex"):
        if not _is_default_parameter(ctx, "provider_id"):
            raise typer.BadParameter(
                "--provider-id is only supported for OpenCode and Codex",
                param_hint="--provider-id",
            )
    elif provider_id is not None:
        validate_provider_id(provider_id)

    client = get_client(ctx)
    if profile is not None:
        if agent not in ("claude", "codex"):
            raise typer.BadParameter(
                "Profiles are only supported for Claude and Codex",
                param_hint="--profile",
            )
        if not _is_default_parameter(ctx, "model"):
            raise typer.BadParameter(
                "--profile cannot be combined with --default-model; "
                "configure the profile to change its model",
                param_hint="--profile",
            )
        if not _is_default_parameter(ctx, "provider_id"):
            raise typer.BadParameter(
                "--profile cannot be combined with --provider-id. "
                "Configure the profile to change its provider ID",
                param_hint="--provider-id",
            )
        if deployment is not None:
            raise typer.BadParameter(
                "--profile cannot be combined with --deployment",
                param_hint="--deployment",
            )

    if deployment is not None:
        try:
            model_name = model_for(ctx, model, deployment)
        except NotFound as err:
            raise typer.BadParameter(str(err), param_hint="--deployment") from err
    else:
        model_name = model or default_model_name()
    reconfigure = (
        f"Run `alcf-ai agent configure {agent} --profile {profile}` to upgrade it."
    )
    env = os.environ.copy()
    launch_args: list[str] = []
    match agent:
        case "claude":
            if profile is not None:
                profile_path = claude_profile_path(profile)
                if not profile_path.is_file():
                    raise typer.BadParameter(
                        f"Claude profile {profile!r} does not exist at {profile_path}; "
                        f"run `alcf-ai agent configure claude --profile {profile}` first",
                        param_hint="--profile",
                    )
                warn_if_legacy(profile_path, reconfigure)
                launch_args = ["--settings", str(profile_path)]
            else:
                selected = _launch_model(ctx, agent, model_name)
                env.update(
                    claude_environment(
                        str(client.base_url),
                        get_access_token(INFERENCE_SERVICE),
                        selected,
                        deployment=deployment,
                    )
                )
        case "opencode":
            selected = _launch_model(ctx, agent, model_name)
            env.update(
                opencode_environment(
                    str(client.base_url),
                    get_access_token(INFERENCE_SERVICE),
                    selected,
                    token_helper=token_helper_command(),
                    provider_id=provider_id,
                    deployment=deployment,
                )
            )
        case "codex":
            try:
                if profile is not None:
                    profile_path = _codex_profile_path(profile)
                    if not profile_path.is_file():
                        raise typer.BadParameter(
                            f"Codex profile {profile!r} does not exist at "
                            f"{profile_path}; run `alcf-ai agent configure codex "
                            f"--profile {profile}` first",
                            param_hint="--profile",
                        )
                    require_codex_profile_version(codex_version())
                    warn_if_legacy(profile_path, reconfigure)
                    launch_args = ["--profile", profile]
                else:
                    selected = _launch_model(ctx, agent, model_name)
                    version = codex_version()
                    codex_env, launch_args = codex_launch(
                        str(client.base_url),
                        get_access_token(INFERENCE_SERVICE),
                        selected,
                        version=version,
                        provider_id=provider_id,
                        deployment=deployment,
                        catalog_path=codex_launch_catalog(selected, version),
                    )
                    env.update(codex_env)
            except (
                OSError,
                RuntimeError,
                subprocess.SubprocessError,
                ValueError,
            ) as err:
                typer.echo(f"Could not configure codex: {err}", err=True)
                raise typer.Exit(1) from err
        case "aider":
            selected = _launch_model(ctx, agent, model_name)
            env.update(
                aider_environment(
                    str(client.base_url),
                    get_access_token(INFERENCE_SERVICE),
                    selected,
                    deployment=deployment,
                )
            )

    try:
        os.execvpe(agent, [agent, *launch_args, *ctx.args], env)
    except FileNotFoundError as err:
        typer.echo(f"{agent} is not installed (not found on your PATH)", err=True)
        raise typer.Exit(127) from err
    except OSError as err:
        typer.echo(f"Could not execute {agent}: {err}", err=True)
        raise typer.Exit(1) from err


def _report_configured(
    agent: Agent,
    selected: list[AgentModel],
    path: Path,
    profile: str | None,
    provider_id: str | None,
) -> None:
    """Say what was written, how to start the agent, and what is left over."""
    default = selected[0]
    context = f" [dim]({fmt_int(default.context_window)} token context)[/]"
    if agent == "claude":
        # Claude Code has no model list: one model serves every tier.
        console.print(f"Configured claude to use [bold]{default.id}[/]{context}")
    elif agent == "codex":
        console.print(f"Configured codex with {len(selected)} model(s)")
    else:
        console.print(
            f"Configured {agent} with {len(selected)} model(s), "
            f"such as [bold]{default.id}[/]{context}"
        )
    console.print(f"  Wrote {path}", soft_wrap=True, highlight=False)

    match agent:
        case "claude":
            start = f"claude --settings {path}" if profile else "claude"
        case "codex":
            start = f"codex --profile {profile}" if profile else "codex"
        case "opencode":
            start = f"opencode -m {provider_id or OPENCODE_PROVIDER_KEY}/{default.id}"
        case "pi":
            start = f"pi --provider {provider_id or PROVIDER_KEY} --model {default.id}"
    console.print(f"  Start it with [bold]{start}[/]", soft_wrap=True, highlight=False)

    rerun = f"Run `alcf-ai agent configure {agent} --no-profile` to upgrade it."
    if agent == "claude" and profile:
        warn_if_legacy(Path.home() / ".claude" / "settings.json", rerun)
    elif agent == "codex":
        codex_home = path.parent
        if profile:
            warn_if_legacy(codex_home / "config.toml", rerun)
        if stale := legacy_codex_profiles(codex_home):
            err_console.print(
                f"[yellow]{len(stale)} per-cluster Codex profile(s) from alcf-ai 0.x "
                f"remain in {codex_home} (such as {stale[0].name}). They use "
                "deprecated URLs and can be deleted.[/]"
            )


@cli.command()
def configure(
    ctx: typer.Context,
    agent: Annotated[Agent, typer.Argument(help="Which coding agent to configure.")],
    models: Annotated[
        list[str] | None,
        typer.Option(
            "--model",
            "-m",
            help=(
                "Only include this model (repeatable); the first is the default. "
                "Default: every LLM you can use."
            ),
        ),
    ] = None,
    provider_id: Annotated[
        str | None,
        typer.Option(
            "--provider-id",
            help="Exact provider ID for generated OpenCode, Codex, or pi configuration",
        ),
    ] = None,
    profile: Annotated[
        str,
        typer.Option(
            "--profile",
            help="Settings profile name (Claude and Codex)",
        ),
    ] = "alcf",
    no_profile: Annotated[
        bool,
        typer.Option(
            "--no-profile",
            help="Update the base config instead of creating a Claude/Codex profile",
        ),
    ] = False,
    yes: Annotated[
        bool,
        typer.Option(
            "--yes",
            "-y",
            help="Approve all configuration file overwrites without prompting",
        ),
    ] = False,
) -> None:
    """
    Add the gateway as a model provider in a coding agent's configuration.

    Model entries carry the context window and capabilities the catalog
    publishes.  The agent runs `alcf-tokens get-token inference` (or
    `alcf-ai auth get-access-token`) to refresh its access token; if neither
    can be found, the current token is embedded and you must re-run this
    command after it expires.

    Claude Code, Codex, OpenCode, and pi use their native session-affinity
    headers when available.
    """
    if agent not in ("opencode", "codex", "pi"):
        if not _is_default_parameter(ctx, "provider_id"):
            raise typer.BadParameter(
                "--provider-id is only supported for OpenCode, Codex, and pi",
                param_hint="--provider-id",
            )
    elif provider_id is not None:
        validate_provider_id(provider_id)

    if no_profile:
        if agent not in ("claude", "codex"):
            raise typer.BadParameter(
                "--no-profile is only supported for Claude and Codex",
                param_hint="--no-profile",
            )
        if not _is_default_parameter(ctx, "profile"):
            raise typer.BadParameter(
                "--no-profile cannot be combined with --profile",
                param_hint="--no-profile",
            )
    if agent not in ("claude", "codex") and not _is_default_parameter(ctx, "profile"):
        raise typer.BadParameter(
            "Profiles are only supported for Claude and Codex",
            param_hint="--profile",
        )
    profile_name = None if no_profile else profile

    # Reject invalid profile names before discovery and credential acquisition.
    if profile_name is not None and agent == "codex":
        _codex_profile_path(profile_name)
    elif profile_name is not None and agent == "claude":
        claude_profile_path(profile_name)

    client = get_client(ctx)
    endpoints = AGENT_ENDPOINTS[agent]
    catalog = client.catalog.models()
    try:
        selected = select_models(catalog, models or [], endpoints)
    except ValueError as err:
        raise typer.BadParameter(str(err), param_hint="--model") from err
    if models is None:
        preferred = default_model_name()
        preferred_ids = {
            m.name for m in catalog if m.name == preferred or preferred in m.aliases
        }
        selected.sort(key=lambda m: m.id not in preferred_ids)
    if not selected:
        raise typer.BadParameter(
            f"No models serving {' or '.join(sorted(endpoints))} to configure."
        )

    replace_default = not _is_default_parameter(ctx, "models")
    token_helper = token_helper_command()
    api_key = get_access_token(INFERENCE_SERVICE)
    approval = _AUTO_APPROVE_OVERWRITES.set(yes)
    try:
        if agent == "codex":
            path = configure_codex(
                str(client.base_url),
                api_key,
                selected,
                token_helper=token_helper,
                profile=profile_name,
                provider_id=provider_id,
                replace_default=replace_default,
            )
        elif agent == "claude":
            path = configure_claude(
                str(client.base_url),
                api_key,
                selected,
                token_helper=token_helper,
                profile=profile_name,
                replace_default=replace_default,
            )
        else:
            configurator = configure_opencode if agent == "opencode" else configure_pi
            path = configurator(
                str(client.base_url),
                api_key,
                selected,
                token_helper=token_helper,
                provider_id=provider_id,
                replace_default=replace_default,
            )
    except ConfigLoadError as err:
        err_console.print(f"[red]{err}[/]")
        raise typer.Exit(1) from err
    except RuntimeError as err:  # codex must be installed to be configured
        err_console.print(f"[red]Could not configure {agent}: {err}[/]")
        raise typer.Exit(1) from err
    finally:
        _AUTO_APPROVE_OVERWRITES.reset(approval)
    _report_configured(agent, selected, path, profile_name, provider_id)
    if token_helper is None:
        console.print(
            "[yellow]Could not find a token helper (alcf-tokens or alcf-ai); "
            "embedded the current access token instead. Re-run this command "
            "when it expires.[/]"
        )
    else:
        console.print(
            "[dim]Access tokens refresh automatically. If the agent reports an "
            "authentication error, run `alcf-tokens login`.[/]"
        )
