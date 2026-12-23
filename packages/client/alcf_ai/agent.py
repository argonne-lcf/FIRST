"""
Generate coding-agent configuration (opencode, pi, codex, claude) for the gateway.

A single provider points at the federated routes; per-model entries carry the
context window and capabilities published by the catalog.
"""

import copy
import json
import logging
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Literal, Protocol

import httpx
import tomlkit
import typer
from pydantic import BaseModel, ConfigDict
from tomlkit.exceptions import TOMLKitError

from first_common.schema.resources.read import ModelPublic

from .inference import slugify

logger = logging.getLogger(__name__)

_AUTO_APPROVE_OVERWRITES: ContextVar[bool] = ContextVar(
    "auto_approve_overwrites", default=False
)

Agent = Literal["opencode", "codex", "pi", "claude"]
AGENTS: tuple[Agent, ...] = ("opencode", "codex", "pi", "claude")

PROVIDER_KEY = "alcf-inference-service"
PROVIDER_NAME = "ALCF Inference Service"

# Endpoints an agent can drive; a model qualifies if it serves any of them.
_OPENAI_ENDPOINTS = frozenset({"chat/completions", "responses"})
AGENT_ENDPOINTS: dict[str, frozenset[str]] = {
    "opencode": _OPENAI_ENDPOINTS,
    "codex": _OPENAI_ENDPOINTS,
    "pi": _OPENAI_ENDPOINTS,
    "claude": frozenset({"messages"}),
    "aider": _OPENAI_ENDPOINTS,
}

# Effort levels pi understands, in ascending order.
_PI_LEVELS = ("minimal", "low", "medium", "high", "xhigh", "max")

# npm package (alcf-ai-opencode-plugin) that injects a refreshed token.
OPENCODE_PLUGIN_PACKAGE = "alcf-ai-opencode-plugin"
# The plugin only injects tokens for provider IDs starting with
# "alcf-inference-service-", so the bare PROVIDER_KEY would be sent the
# placeholder apiKey and rejected by the gateway.
OPENCODE_PROVIDER_KEY = f"{PROVIDER_KEY}-federated"


def validate_provider_id(provider_id: str) -> None:
    if not provider_id:
        raise typer.BadParameter(
            "Provider ID must not be empty", param_hint="--provider-id"
        )
    if "/" in provider_id or any(char.isspace() for char in provider_id):
        raise typer.BadParameter(
            "Provider ID must not contain whitespace or '/'",
            param_hint="--provider-id",
        )


# Command-based provider auth (auto token refresh) requires codex >= 0.118.0.
_CODEX_AUTH_COMMAND_VERSION = (0, 118, 0)

_CODEX_EXTERNAL_PROFILE_VERSION = (0, 134, 0)


# --- Capability metadata ------------------------------------------------------------


class Reasoning(BaseModel):
    model_config = ConfigDict(extra="ignore")
    supported: bool = False
    default_effort: str | None = None
    effort_levels: list[str] = []
    separate_output: bool = False


class ToolCalling(BaseModel):
    model_config = ConfigDict(extra="ignore")
    supported: bool = False


class ModelCapabilities(BaseModel):
    """
    The client-neutral capability metadata a Model may publish in its
    ``capabilities`` object.  Unknown keys are ignored so the catalog can grow.
    """

    model_config = ConfigDict(extra="ignore")
    input_modalities: list[str] = ["text"]
    tool_calling: ToolCalling = ToolCalling()
    reasoning: Reasoning = Reasoning()
    max_output_tokens: int | None = None


@dataclass(frozen=True)
class AgentModel:
    """What an agent needs to know about one Model."""

    id: str
    name: str
    context_window: int | None
    endpoints: tuple[str, ...]
    capabilities: ModelCapabilities
    aliases: tuple[str, ...] = ()

    @classmethod
    def from_summary(cls, m: ModelPublic) -> "AgentModel":
        return cls(
            id=m.name,
            name=m.display_name or m.name,
            context_window=m.max_model_len,
            endpoints=tuple(m.supported_endpoints),
            capabilities=ModelCapabilities.model_validate(m.capabilities),
            aliases=tuple(m.aliases),
        )

    @property
    def supports_responses(self) -> bool:
        return "responses" in self.endpoints

    @property
    def supports_chat(self) -> bool:
        return "chat/completions" in self.endpoints

    @property
    def supports_messages(self) -> bool:
        return "messages" in self.endpoints


def select_models(
    models: list[ModelPublic],
    names: list[str],
    endpoints: frozenset[str] = _OPENAI_ENDPOINTS,
) -> list[AgentModel]:
    """
    Models serving any of ``endpoints``, optionally restricted to ``names``
    (matched against name or alias).  Models come back in the order ``names``
    lists them, else sorted by name; the first is the agent's default.
    """

    def matches(n: str, m: ModelPublic) -> bool:
        return n == m.name or n in m.aliases

    if names:
        missing = [n for n in names if not any(matches(n, m) for m in models)]
        if missing:
            raise ValueError(f"Unknown or inaccessible model(s): {', '.join(missing)}")
        models = sorted(
            (m for m in models if any(matches(n, m) for n in names)),
            key=lambda m: next(i for i, n in enumerate(names) if matches(n, m)),
        )
    else:
        models = sorted(models, key=lambda m: m.name)
    return [
        AgentModel.from_summary(m)
        for m in models
        if endpoints & set(m.supported_endpoints)
    ]


def _supported_modalities(modalities: list[str], allowed: tuple[str, ...]) -> list[str]:
    """``modalities`` deduplicated and restricted to those an agent's schema knows."""
    return [m for m in dict.fromkeys(modalities) if m in allowed]


def federated_url(base_url: str) -> str:
    return f"{base_url.rstrip('/')}/federated/v1"


def route_url(base_url: str, deployment: str | None = None) -> str:
    """The OpenAI-style base URL: federated, or pinned to one ``deployment``."""
    if deployment is None:
        return federated_url(base_url)
    return f"{base_url.rstrip('/')}/deployments/{slugify(deployment)}/v1"


def token_helper_command() -> list[str] | None:
    """
    Command that silently refreshes and prints an inference access token.

    Returns None when no way to run the helper was found.
    """
    # uv prunes its cache, so an executable in there is not a durable helper.
    cache = Path(os.environ.get("UV_CACHE_DIR", Path.home() / ".cache" / "uv"))
    if uv := shutil.which("uv"):
        try:
            output = subprocess.check_output(
                [uv, "cache", "dir"], text=True, stderr=subprocess.DEVNULL
            )
            cache = Path(output.strip())
        except (OSError, subprocess.SubprocessError):
            pass

    def durable(exe: str | Path) -> bool:
        return cache.resolve() not in Path(exe).resolve().parents

    if (exe := shutil.which("alcf-tokens")) and durable(exe):
        return [exe, "get-token", "inference"]
    if (exe := shutil.which("alcf-ai")) and durable(exe):
        return [exe, "auth", "get-access-token"]
    argv0 = Path(sys.argv[0])
    if argv0.name.startswith("alcf-ai") and argv0.is_file() and durable(argv0):
        return [str(argv0.resolve()), "auth", "get-access-token"]
    if uvx := shutil.which("uvx"):
        return [uvx, "alcf-tokens", "get-token", "inference"]
    return None


def _version_tuple(version: str) -> tuple[int, ...]:
    # Drop any prerelease suffix: "0.120.0-alpha.1" -> (0, 120, 0).
    return tuple(int(p) for p in version.split("-")[0].split(".") if p.isdigit())


# --- Config file helpers ------------------------------------------------------------


class ConfigLoadError(RuntimeError):
    """An existing agent config file could not be read or parsed."""

    def __init__(self, path: Path, reason: object) -> None:
        super().__init__(
            f"Refusing to modify {path}: the existing file could not be loaded "
            f"({reason}). Fix or move it aside, then re-run this command."
        )
        self.path = path


def _load_json(path: Path) -> dict[str, Any]:
    try:
        with path.open() as f:
            data = json.load(f)
    except FileNotFoundError:
        return {}
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as err:
        raise ConfigLoadError(path, err) from err
    if not isinstance(data, dict):
        raise ConfigLoadError(path, "top-level value is not a JSON object")
    return data


def _load_toml(path: Path) -> tomlkit.TOMLDocument:
    try:
        with path.open() as f:
            return tomlkit.load(f)
    except FileNotFoundError:
        return tomlkit.TOMLDocument()
    except (OSError, UnicodeDecodeError, TOMLKitError) as err:
        raise ConfigLoadError(path, err) from err


def _confirm_overwrite(path: Path) -> None:
    if not _AUTO_APPROVE_OVERWRITES.get():
        typer.confirm(
            f"Overwrite {path}? A backup will be created first",
            default=False,
            abort=True,
        )


def _write_config_files(files: list[tuple[Path, str]]) -> None:
    """Confirm every changed file, then back up and atomically replace them."""
    pending: list[tuple[Path, Path, str, bytes | None]] = []
    for path, content in files:
        # Write through symlinks (e.g. dotfile managers) rather than replacing them.
        target = path.resolve()
        target.parent.mkdir(exist_ok=True, parents=True)
        try:
            existing: bytes | None = target.read_bytes()
        except FileNotFoundError:
            existing = None
        if existing == content.encode():
            continue
        if existing is not None:
            _confirm_overwrite(path)
        pending.append((path, target, content, existing))

    for path, target, content, existing in pending:
        if existing is not None:
            timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
            backup = target.with_name(f"{target.name}.bak.{timestamp}")
            shutil.copy2(target, backup)
            logger.info(f"Backed up your previous {path.name} as {backup.name}")
        _replace_file(target, content, keep_mode=existing is not None)


def _write_config_file(path: Path, content: str) -> None:
    """
    Atomically write ``content`` to ``path``.

    If the file already exists with different contents, a copy is first saved
    alongside it as ``<name>.bak.<timestamp>``.
    """
    _write_config_files([(path, content)])


def _replace_file(target: Path, content: str, *, keep_mode: bool) -> None:
    fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(content)
        if keep_mode:
            shutil.copymode(target, tmp)
        os.replace(tmp, target)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def _write_generated_json(path: Path, data: dict[str, Any]) -> None:
    """Write a file only alcf-ai ever writes: nothing to confirm or back up."""
    path.parent.mkdir(exist_ok=True, parents=True)
    _replace_file(path, json.dumps(data, indent=2) + "\n", keep_mode=False)


def _write_json(path: Path, config: dict[str, Any]) -> None:
    _write_config_file(path, json.dumps(config, indent=2) + "\n")


def _write_toml(path: Path, config: tomlkit.TOMLDocument) -> None:
    # Round trips can change blank lines; don't prompt or back up for those.
    if path.is_file() and _load_toml(path) == config:
        return
    _write_config_file(path, tomlkit.dumps(config))


# --- Migration from alcf-ai 0.x -------------------------------------------------------

# alcf-ai 0.x registered one provider per cluster, each at a deprecated
# {gateway}/resource_server/{cluster}/{framework}/v1 URL.
_LEGACY_ROUTE = "/resource_server/"


def _legacy_providers(
    providers: Any, url_of: Callable[[dict[str, Any]], Any]
) -> set[str]:
    """
    Keys of the per-cluster providers alcf-ai 0.x generated.  They carry our
    provider ID or display name, so a provider the user wrote is never matched.
    """
    if not isinstance(providers, dict):
        return set()
    return {
        str(key)
        for key, p in providers.items()
        if isinstance(p, dict)
        and _LEGACY_ROUTE in str(url_of(p) or "")
        and (
            str(key).startswith(PROVIDER_KEY)
            or str(p.get("name", "")).startswith(PROVIDER_NAME)
        )
    }


def _model_id(models: list[AgentModel], name: str) -> str | None:
    """The canonical ID of the configured model called ``name`` (or an alias)."""
    return next((m.id for m in models if name == m.id or name in m.aliases), None)


def _migrate_model_refs(
    value: Any, legacy: set[str], new_key: str, models: list[AgentModel]
) -> tuple[Any, set[str]]:
    """
    Rewrite every ``{legacy provider}/{model}`` string within ``value`` to the
    federated provider.  Also returns the references to models that are not
    configured: they are left alone, so their providers must be kept.
    """
    if isinstance(value, dict):
        pairs = {
            k: _migrate_model_refs(v, legacy, new_key, models) for k, v in value.items()
        }
        return (
            {k: v for k, (v, _) in pairs.items()},
            set().union(*(kept for _, kept in pairs.values())),
        )
    if isinstance(value, list):
        items = [_migrate_model_refs(v, legacy, new_key, models) for v in value]
        return [v for v, _ in items], set().union(*(kept for _, kept in items))
    if isinstance(value, str):
        if value in legacy:
            return new_key, set()
        provider, _, name = value.partition("/")
        if provider in legacy and name:
            if "*" in name:  # e.g. pi's enabledModels: "{provider}/*"
                return f"{new_key}/{name}", set()
            if model_id := _model_id(models, name):
                return f"{new_key}/{model_id}", set()
            return value, {value}
    return value, set()


def _providers_of(refs: set[str]) -> set[str]:
    return {ref.partition("/")[0] for ref in refs}


def _report_migration(migrated: set[str], unmapped: set[str]) -> None:
    if migrated:
        logger.info(
            f"Replacing {len(migrated)} per-cluster provider(s) from alcf-ai 0.x "
            f"with the federated provider: {', '.join(sorted(migrated))}"
        )
    if unmapped:
        logger.warning(
            f"Kept {', '.join(sorted(_providers_of(unmapped)))}, because your settings "
            f"use {', '.join(sorted(unmapped))} and no such model is being configured. "
            "Its cluster URL is deprecated: choose another model, then re-run this "
            "command."
        )


def warn_if_legacy(path: Path, fix: str) -> None:
    """Warn when the config file at ``path`` still targets the 0.x cluster URLs."""
    try:
        legacy = _LEGACY_ROUTE in path.read_text()
    except (OSError, UnicodeDecodeError):
        return
    if legacy:
        logger.warning(f"{path} still uses deprecated per-cluster URLs. {fix}")


# --- opencode ---------------------------------------------------------------------


def opencode_model_entry(model: AgentModel) -> dict[str, Any]:
    caps = model.capabilities
    entry: dict[str, Any] = {"name": model.name, "timeout": False}
    if model.context_window:
        entry["limit"] = {
            "context": model.context_window,
            "output": caps.max_output_tokens or 0,
        }
    entry["modalities"] = {"input": caps.input_modalities}
    if caps.tool_calling.supported:
        entry["tool_call"] = True
    if caps.reasoning.supported:
        entry["reasoning"] = True
        if caps.reasoning.default_effort and caps.reasoning.effort_levels:
            entry["options"] = {"reasoningEffort": caps.reasoning.default_effort}
            entry["variants"] = {
                lvl: {"reasoningEffort": lvl} for lvl in caps.reasoning.effort_levels
            }
        if caps.reasoning.separate_output:
            entry["interleaved"] = {"field": "reasoning"}
    return entry


def opencode_v2_model_entry(model: AgentModel) -> dict[str, Any]:
    """A model entry in opencode 2's native config schema."""
    caps = model.capabilities
    entry: dict[str, Any] = {"name": model.name}
    capabilities: dict[str, Any] = {"tools": caps.tool_calling.supported}
    if caps.input_modalities:
        capabilities["input"] = caps.input_modalities
    if caps.reasoning.supported:
        controls: dict[str, Any] = {"supported": True}
        if caps.reasoning.effort_levels:
            controls["effort"] = caps.reasoning.effort_levels
        capabilities["reasoning"] = controls
        if caps.reasoning.default_effort:
            entry["settings"] = {"reasoningEffort": caps.reasoning.default_effort}
        if caps.reasoning.separate_output:
            entry["compatibility"] = {"reasoningField": "reasoning"}
    entry["capabilities"] = capabilities
    if model.context_window:
        entry["limit"] = {"context": model.context_window}
    return entry


def opencode_version() -> str:
    """The installed opencode CLI version (e.g. "1.18.35")."""
    opencode = shutil.which("opencode")
    if opencode is None:
        raise RuntimeError("opencode CLI is not installed")
    output = subprocess.check_output([opencode, "--version"], text=True).strip()
    match = re.search(r"\d+(?:\.\d+)+", output)
    if match is None:
        raise ValueError(f"unrecognized version output: {output!r}")
    return match.group()


def _opencode_plugin_id(entry: Any) -> str:
    """The npm package name of an opencode plugin entry, without any version."""
    if isinstance(entry, str):
        package = entry
    elif isinstance(entry, list):
        package = entry[0] if entry else ""
    elif isinstance(entry, dict):
        package = entry.get("package", "")
    else:
        package = ""
    return re.sub(r"@[\w.\-+]+$", "", str(package))


def _without_plugin(plugins: list[Any]) -> list[Any]:
    return [p for p in plugins if _opencode_plugin_id(p) != OPENCODE_PLUGIN_PACKAGE]


def _opencode_plugin_options(
    token_helper: list[str], provider_id: str | None
) -> dict[str, Any]:
    options: dict[str, Any] = {"tokenHelper": token_helper}
    if provider_id is not None:
        options["providerIdPattern"] = re.escape(provider_id)
    return options


def _clear_opencode_plugin_cache() -> None:
    """
    Drop opencode's cached copy of the plugin so it installs the current release;
    opencode otherwise keeps reusing the cached package.
    """
    for cache in ("packages", "npm"):
        for path in (Path.home() / ".cache" / "opencode" / cache).glob(
            f"{OPENCODE_PLUGIN_PACKAGE}*"
        ):
            try:
                shutil.rmtree(path)
            except OSError as err:
                logger.debug(f"Could not clear cached opencode plugin at {path}: {err}")
            else:
                logger.info(f"Cleared the cached opencode plugin at {path}")


def _configure_opencode_v1(
    config: dict[str, Any],
    base_url: str,
    api_key: str,
    models: list[AgentModel],
    token_helper: list[str] | None,
    provider_id: str | None,
    deployment: str | None,
) -> None:
    providers = config.setdefault("provider", {})
    # An earlier release wrote the bare key, which the plugin does not match.
    providers.pop(PROVIDER_KEY, None)
    providers[provider_id or OPENCODE_PROVIDER_KEY] = {
        "name": PROVIDER_NAME,
        "npm": "@ai-sdk/openai-compatible",
        "options": {
            "baseURL": route_url(base_url, deployment),
            "apiKey": "alcf-ai-auto-refresh" if token_helper else api_key,
        },
        "models": {m.id: opencode_model_entry(m) for m in models},
    }

    # opencode installs this npm plugin itself; it injects a refreshed token.
    plugins = _without_plugin(config.get("plugin", []))
    if token_helper:
        options = _opencode_plugin_options(token_helper, provider_id)
        plugins.append([OPENCODE_PLUGIN_PACKAGE, options])
    config["plugin"] = plugins


def _configure_opencode_v2(
    config: dict[str, Any],
    base_url: str,
    api_key: str,
    models: list[AgentModel],
    token_helper: list[str] | None,
    provider_id: str | None,
    deployment: str | None,
    retained_legacy: set[str],
) -> None:
    providers = config.setdefault("providers", {})
    # An earlier release wrote the bare key, which the plugin does not match.
    providers.pop(PROVIDER_KEY, None)
    providers[provider_id or OPENCODE_PROVIDER_KEY] = {
        "name": PROVIDER_NAME,
        "package": "@opencode/ai/providers/openai-compatible",
        "settings": {
            "baseURL": route_url(base_url, deployment),
            "apiKey": "alcf-ai-auto-refresh" if token_helper else api_key,
            "headerTimeout": False,
            "chunkTimeout": False,
        },
        "models": {m.id: opencode_v2_model_entry(m) for m in models},
    }

    # Drop entries an earlier run wrote in the V1 schema.
    legacy_providers = config.get("provider")
    if isinstance(legacy_providers, dict):
        for key in [
            k
            for k in legacy_providers
            if k.startswith(PROVIDER_KEY) and k not in retained_legacy
        ]:
            del legacy_providers[key]
        if not legacy_providers:
            del config["provider"]

    # opencode installs this npm plugin itself; it injects a refreshed token.
    plugins = _without_plugin(config.get("plugins", []))
    if token_helper:
        plugins.append(
            {
                "package": OPENCODE_PLUGIN_PACKAGE,
                "options": _opencode_plugin_options(token_helper, provider_id),
            }
        )
    config["plugins"] = plugins

    legacy_plugins = config.get("plugin")
    if isinstance(legacy_plugins, list):
        if kept := _without_plugin(legacy_plugins):
            config["plugin"] = kept
        else:
            del config["plugin"]


def _migrate_opencode_config(
    config: dict[str, Any], models: list[AgentModel], new_key: str
) -> set[str]:
    """Drop unused 0.x providers and return those needed by model references."""
    tables = {
        "provider": lambda p: (p.get("options") or {}).get("baseURL"),
        "providers": lambda p: (p.get("settings") or {}).get("baseURL"),
    }
    legacy = {
        table: _legacy_providers(config.get(table), url_of) - {new_key}
        for table, url_of in tables.items()
    }
    if not (keys := set().union(*legacy.values())):
        return set()
    unmapped: set[str] = set()
    for name in [k for k in config if k not in tables]:
        config[name], refs = _migrate_model_refs(config[name], keys, new_key, models)
        unmapped |= refs
    drop = keys - _providers_of(unmapped)
    for table, found in legacy.items():
        for key in found & drop:
            del config[table][key]
    _report_migration(drop, unmapped)
    return keys & _providers_of(unmapped)


def _update_opencode_config(
    config: dict[str, Any],
    base_url: str,
    api_key: str,
    models: list[AgentModel],
    token_helper: list[str] | None,
    version: str | None,
    provider_id: str | None = None,
    deployment: str | None = None,
) -> None:
    retained_legacy = _migrate_opencode_config(
        config, models, provider_id or OPENCODE_PROVIDER_KEY
    )
    if version is None:
        try:
            version = opencode_version()
        except (OSError, RuntimeError, subprocess.SubprocessError, ValueError) as err:
            logger.warning(
                f"Could not detect the installed opencode version ({err}); using "
                "the V1 configuration schema, which opencode 2 also reads."
            )
    if version is not None and _version_tuple(version) >= (2,):
        _configure_opencode_v2(
            config,
            base_url,
            api_key,
            models,
            token_helper,
            provider_id,
            deployment,
            retained_legacy,
        )
    else:
        _configure_opencode_v1(
            config, base_url, api_key, models, token_helper, provider_id, deployment
        )


def configure_opencode(
    base_url: str,
    api_key: str,
    models: list[AgentModel],
    *,
    token_helper: list[str] | None = None,
    version: str | None = None,
    provider_id: str | None = None,
    replace_default: bool = False,
) -> Path:
    """
    Register the gateway as an opencode provider, in opencode 2's native
    schema when that version (or newer) is installed.
    """
    path = Path.home() / ".config" / "opencode" / "opencode.jsonc"
    config = _load_json(path)
    _update_opencode_config(
        config, base_url, api_key, models, token_helper, version, provider_id
    )
    if replace_default or not config.get("model"):
        config["model"] = f"{provider_id or OPENCODE_PROVIDER_KEY}/{models[0].id}"

    _write_json(path, config)
    _clear_opencode_plugin_cache()
    return path


def opencode_environment(
    base_url: str,
    api_key: str,
    model: AgentModel,
    *,
    token_helper: list[str] | None = None,
    version: str | None = None,
    provider_id: str | None = None,
    deployment: str | None = None,
) -> dict[str, str]:
    """Build an isolated opencode configuration without editing config files."""
    config: dict[str, Any] = {}
    _update_opencode_config(
        config,
        base_url,
        api_key,
        [model],
        token_helper,
        version,
        provider_id,
        deployment,
    )
    config["model"] = f"{provider_id or OPENCODE_PROVIDER_KEY}/{model.id}"
    return {"OPENCODE_CONFIG_CONTENT": json.dumps(config)}


# --- pi ---------------------------------------------------------------------------


# pi honors ``sessionAffinityFormat`` from 0.80.7.  Before that, its Responses
# requests carry the session only as ``session_id``, which the gateway does not
# accept (nginx drops header names with underscores), while its Chat Completions
# requests also send the supported ``x-session-affinity``.
_PI_SESSION_FORMAT_VERSION = (0, 80, 7)


def pi_version() -> str | None:
    """The installed pi version, or None if it cannot be determined."""
    if (pi := shutil.which("pi")) is None:
        return None
    try:
        proc = subprocess.run(
            [pi, "--version"], capture_output=True, text=True, timeout=30
        )
    except (OSError, subprocess.SubprocessError):
        return None
    match = re.search(r"\d+(?:\.\d+)+", proc.stdout + proc.stderr)
    return match.group() if match else None


def pi_model_entry(model: AgentModel, *, use_responses: bool = True) -> dict[str, Any]:
    caps = model.capabilities
    responses = model.supports_responses and (use_responses or not model.supports_chat)
    entry: dict[str, Any] = {
        "id": model.id,
        "name": model.name,
        "api": "openai-responses" if responses else "openai-completions",
    }
    # pi's models.json schema knows only text/image
    if inputs := _supported_modalities(caps.input_modalities, ("text", "image")):
        entry["input"] = inputs
    if model.context_window:
        entry["contextWindow"] = model.context_window
    if caps.max_output_tokens:
        entry["maxTokens"] = caps.max_output_tokens
    if caps.reasoning.supported:
        entry["reasoning"] = True
        if caps.reasoning.effort_levels:
            entry["thinkingLevelMap"] = {
                lvl: lvl if lvl in caps.reasoning.effort_levels else None
                for lvl in _PI_LEVELS
            }
            entry["compat"] = {"supportsReasoningEffort": True}
    return entry


def _migrate_pi_config(
    providers: dict[str, Any],
    settings: dict[str, Any],
    models: list[AgentModel],
    new_key: str,
) -> None:
    """Drop the providers alcf-ai 0.x wrote, repointing pi's default model."""
    legacy = _legacy_providers(providers, lambda p: p.get("baseUrl")) - {new_key}
    if not legacy:
        return
    unmapped: set[str] = set()
    if (default := settings.get("defaultProvider")) in legacy:
        name = settings.get("defaultModel")
        if name is None:
            settings["defaultProvider"] = new_key
        elif model_id := _model_id(models, str(name)):
            settings["defaultProvider"] = new_key
            settings["defaultModel"] = model_id
        else:
            unmapped.add(f"{default}/{name}")
    if "enabledModels" in settings:
        settings["enabledModels"], refs = _migrate_model_refs(
            settings["enabledModels"], legacy, new_key, models
        )
        unmapped |= refs
    drop = legacy - _providers_of(unmapped)
    for key in drop:
        del providers[key]
    _report_migration(drop, unmapped)


def configure_pi(
    base_url: str,
    api_key: str,
    models: list[AgentModel],
    *,
    token_helper: list[str] | None = None,
    provider_id: str | None = None,
    replace_default: bool = False,
    version: str | None = None,
) -> Path:
    path = Path.home() / ".pi" / "agent" / "models.json"
    settings_path = path.with_name("settings.json")
    config = _load_json(path)
    settings = _load_json(settings_path)
    key = provider_id or PROVIDER_KEY
    providers = config.setdefault("providers", {})
    _migrate_pi_config(providers, settings, models, key)

    version = version or pi_version()
    use_responses = (
        version is None or _version_tuple(version) >= _PI_SESSION_FORMAT_VERSION
    )
    if not use_responses:
        logger.warning(
            f"pi {version} sends session IDs the gateway can use only with Chat "
            "Completions, so models are configured for that API. Upgrade pi to "
            "0.80.7 or newer and re-run this command to use the Responses API."
        )
    providers[key] = {
        "baseUrl": federated_url(base_url),
        "api": "openai-completions",
        # pi runs a "!"-prefixed value as a shell command.
        "apiKey": f"!{shlex.join(token_helper)}" if token_helper else api_key,
        # Advertise pi's own session ID as x-session-id for gateway affinity.
        "compat": {
            "supportsDeveloperRole": False,
            "sendSessionAffinityHeaders": True,
            "sessionAffinityFormat": "openrouter",
        },
        "models": [pi_model_entry(m, use_responses=use_responses) for m in models],
    }
    if replace_default or not (
        settings.get("defaultProvider") and settings.get("defaultModel")
    ):
        settings["defaultProvider"] = provider_id or PROVIDER_KEY
        settings["defaultModel"] = models[0].id
    _write_config_files(
        [
            (path, json.dumps(config, indent=2) + "\n"),
            (settings_path, json.dumps(settings, indent=2) + "\n"),
        ]
    )
    return path


# --- codex ------------------------------------------------------------------------

CatalogFetcher = Callable[[str], tuple[dict[str, Any], str]]


def codex_version() -> str:
    """The installed Codex CLI version (e.g. "0.149.1")."""
    codex = shutil.which("codex")
    if codex is None:
        raise RuntimeError("codex CLI is not installed")
    output = subprocess.check_output([codex, "--version"], text=True).strip()
    return output.rsplit(maxsplit=1)[-1].lstrip("v")


def fetch_codex_catalog(version: str) -> tuple[dict[str, Any], str]:
    """The upstream model catalog and base prompt matching a Codex version."""
    base = (
        "https://raw.githubusercontent.com/openai/codex/"
        f"rust-v{version}/codex-rs/models-manager"
    )
    with httpx.Client(timeout=httpx.Timeout(60)) as client:
        catalog = client.get(f"{base}/models.json")
        catalog.raise_for_status()
        prompt = client.get(f"{base}/prompt.md")
        prompt.raise_for_status()
    upstream: dict[str, Any] = catalog.json()
    return upstream, prompt.text


def build_codex_catalog(
    upstream: dict[str, Any],
    prompt_text: str,
    model: AgentModel,
    version: str,
) -> dict[str, Any]:
    """Clone a version-matched upstream catalog entry and adapt it to ``model``."""
    template = next(
        (m for m in upstream["models"] if m.get("slug") == "gpt-5.4"),
        upstream["models"][0],
    )
    entry = copy.deepcopy(template)
    context = model.context_window or 65536
    # Codex's catalog accepts only text/image/audio modalities.
    input_modalities = _supported_modalities(
        model.capabilities.input_modalities, ("text", "image", "audio")
    )
    entry.update(
        {
            "slug": model.id,
            "display_name": model.name,
            "description": f"{model.id} served through the {PROVIDER_NAME}",
            "visibility": "list",
            "supported_in_api": True,
            "priority": 0,
            "minimal_client_version": version,
            "availability_nux": None,
            "upgrade": None,
            "context_window": context,
            "max_context_window": context,
            "auto_compact_token_limit": None,
            "effective_context_window_percent": 90,
            "comp_hash": None,
            "default_reasoning_level": None,
            "supported_reasoning_levels": [],
            "supports_reasoning_summary_parameter": False,
            "supports_reasoning_summaries": False,
            "default_reasoning_summary": "none",
            "reasoning_summary_format": "none",
            "support_verbosity": False,
            "default_verbosity": None,
            "shell_type": "shell_command",
            # "freeform" sends apply_patch as a Lark-grammar custom tool, which
            # vLLM rejects; codex 0.166 accepts only "freeform" or null.
            "apply_patch_tool_type": None,
            "supports_search_tool": False,
            "web_search_tool_type": "text",
            "experimental_supported_tools": [],
            "input_modalities": input_modalities or ["text"],
            "supports_image_detail_original": False,
            "prefer_websockets": False,
            "use_responses_lite": False,
            "tool_mode": None,
            "multi_agent_version": None,
            "auto_review_model_override": None,
            "model_specialty": None,
            "service_tiers": [],
            "additional_speed_tiers": [],
            "default_service_tier": None,
            "include_skills_usage_instructions": True,
            "include_plugin_usage_instructions": False,
            "include_apps_usage_instructions": False,
        }
    )
    messages = entry.setdefault("model_messages", {})
    messages["instructions_template"] = prompt_text
    messages["instructions_variables"] = None
    entry["base_instructions"] = prompt_text
    for key, value in (
        ("supports_parallel_tool_calls", False),
        ("node_repl_disabled", True),
        ("node_repl_auto_review_required", False),
    ):
        if key in entry:
            entry[key] = value
    return {"models": [entry]}


def _codex_home() -> Path:
    return Path(os.environ.get("CODEX_HOME", Path.home() / ".codex"))


def _codex_profile_path(profile: str) -> Path:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", profile):
        raise typer.BadParameter(
            "Codex profile names must start with a letter or number and contain "
            "only letters, numbers, underscores, and hyphens",
            param_hint="--profile",
        )
    return _codex_home() / f"{profile}.config.toml"


def require_codex_profile_version(version: str) -> None:
    if _version_tuple(version) < _CODEX_EXTERNAL_PROFILE_VERSION:
        raise typer.BadParameter(
            f"Codex {version} does not support external profiles; "
            "upgrade to Codex >= 0.134.0",
            param_hint="--profile",
        )


def configure_codex(
    base_url: str,
    api_key: str,
    models: list[AgentModel],
    *,
    token_helper: list[str] | None = None,
    version: str | None = None,
    fetch_catalog: CatalogFetcher = fetch_codex_catalog,
    profile: str | None = "alcf",
    provider_id: str | None = None,
    replace_default: bool = False,
) -> Path:
    """
    Register the gateway as Codex model providers and generate a version-matched
    model catalog plus a config file per model.

    Codex fixes the wire API per provider: Responses-capable models go under
    ``alcf-inference-service`` and chat-only models under
    ``alcf-inference-service-chat`` (Codex > 0.94 no longer supports chat).

    With a ``token_helper``, Codex >= 0.118.0 runs it to refresh the token;
    older versions get ``api_key`` embedded instead. By default a reusable
    ``alcf`` external profile is written; use ``profile=None`` for the base config.

    An existing default model is kept unless Codex can no longer serve it or
    ``set_default`` asks for the first of ``models``.
    """
    codex_home = _codex_home()
    path = (
        _codex_profile_path(profile)
        if profile is not None
        else codex_home / "config.toml"
    )
    version = version or codex_version()
    if profile is not None:
        require_codex_profile_version(version)
    config = _load_toml(path)
    responses_only = _version_tuple(version) > (0, 94, 0)

    auth: dict[str, Any]
    if token_helper and _version_tuple(version) >= _CODEX_AUTH_COMMAND_VERSION:
        auth = {"auth": {"command": token_helper[0], "args": token_helper[1:]}}
    else:
        if token_helper:
            logger.warning(
                f"Codex {version} does not support provider auth commands; the "
                "embedded token will not auto-refresh. Upgrade to codex >= 0.118.0."
            )
        auth = {"experimental_bearer_token": api_key}

    responses_models = [m for m in models if m.supports_responses]
    chat_models = [m for m in models if not m.supports_responses]
    default_model_id = str(config.get("model", ""))
    replace_incompatible_default = responses_only and any(
        m.id == default_model_id for m in chat_models
    )
    if responses_only and chat_models:
        logger.warning(
            f"Codex {version} only supports the Responses API; skipping "
            f"{', '.join(m.id for m in chat_models)}"
        )
        chat_models = []

    if responses_only and not responses_models:
        raise typer.BadParameter(
            f"No selected models support the Responses API required by Codex {version}.",
            param_hint="--model",
        )

    providers = config.get("model_providers", tomlkit.table())
    assignments: list[tuple[AgentModel, str]] = []
    base_provider_id = provider_id or PROVIDER_KEY
    chat_provider_id = f"{base_provider_id}-chat"
    if responses_models:
        providers[base_provider_id] = {
            "name": PROVIDER_NAME,
            "base_url": federated_url(base_url),
            **auth,
            "wire_api": "responses",
        }
        assignments += [(m, base_provider_id) for m in responses_models]
    if chat_models:
        providers[chat_provider_id] = {
            "name": f"{PROVIDER_NAME} (Chat Completions)",
            "base_url": federated_url(base_url),
            **auth,
            "wire_api": "chat",
        }
        assignments += [(m, chat_provider_id) for m in chat_models]
    legacy = _legacy_providers(providers, lambda p: p.get("base_url")) - {
        base_provider_id,
        chat_provider_id,
    }
    assigned_models = [m for m, _ in assignments]
    unmapped: set[str] = set()
    profiles = config.get("profiles", {})
    if isinstance(profiles, dict):
        for profile_config in profiles.values():
            if not isinstance(profile_config, dict):
                continue
            old_provider = profile_config.get("model_provider")
            if old_provider not in legacy:
                continue
            profile_model = str(profile_config.get("model", ""))
            model_id = _model_id(assigned_models, profile_model)
            if model_id is None:
                unmapped.add(f"{old_provider}/{profile_model}")
            else:
                profile_config["model"] = model_id
                profile_config["model_provider"] = next(
                    key for m, key in assignments if m.id == model_id
                )
    drop = legacy - _providers_of(unmapped)
    for key in drop:
        del providers[key]
    _report_migration(drop, unmapped)
    config["model_providers"] = providers

    # The default used a provider that was just removed: keep its model if the
    # federated provider serves it.
    if config.get("model_provider") in legacy:
        model_id = _model_id(assigned_models, default_model_id)
        if model_id is None:
            replace_incompatible_default = True
        else:
            config["model"] = model_id
            config["model_provider"] = next(
                key for m, key in assignments if m.id == model_id
            )

    # Preserve existing models unless Codex can no longer serve the default.
    if assignments:
        if (
            replace_default
            or not config.get("model")
            or not config.get("model_provider")
            or replace_incompatible_default
        ):
            new_default_model, new_default_provider = next(
                (
                    m,
                    base_provider_id if m.supports_responses else chat_provider_id,
                )
                for m in models
                if not responses_only or m.supports_responses
            )
            config["model"] = new_default_model.id
            config["model_provider"] = new_default_provider
            if replace_incompatible_default:
                logger.warning(
                    f"Replacing incompatible default model {default_model_id!r} "
                    f"with {new_default_model.id!r} for Codex {version}."
                )
        elif provider_id is not None:
            model_id = str(config["model"])
            config["model_provider"] = next(
                (provider for model, provider in assignments if model.id == model_id),
                assignments[0][1],
            )

    catalog_paths: dict[tuple[str, str], Path] = {}
    try:
        upstream, prompt_text = fetch_catalog(version)
    except (httpx.HTTPError, OSError, ValueError) as err:
        logger.warning(f"Skipping codex model catalog generation: {err}")
    else:
        for model, provider in assignments:
            slug = model.id.replace("/", "-")
            catalog_path = codex_home / "catalogs" / f"{slug}.json"
            _write_generated_json(
                catalog_path,
                build_codex_catalog(upstream, prompt_text, model, version),
            )
            catalog_paths[(provider, model.id)] = catalog_path

            model_profile = tomlkit.TOMLDocument()
            model_profile["model_provider"] = provider
            model_profile["model"] = model.id
            model_profile["model_providers"] = {
                provider: copy.deepcopy(providers[provider])
            }
            model_profile["model_catalog_json"] = str(catalog_path)
            _write_toml(codex_home / f"alcf-{slug}.config.toml", model_profile)

    default_provider = str(config.get("model_provider", ""))
    default_model = str(config.get("model", ""))
    if default_catalog_path := catalog_paths.get((default_provider, default_model)):
        config["model_catalog_json"] = str(default_catalog_path)
    _write_toml(path, config)
    return path


def legacy_codex_profiles(codex_home: Path) -> list[Path]:
    """Per-model profiles alcf-ai 0.x generated for the per-cluster URLs."""

    def is_legacy(path: Path) -> bool:
        try:
            return _LEGACY_ROUTE in path.read_text()
        except (OSError, UnicodeDecodeError):
            return False

    return sorted(p for p in codex_home.glob("alcf-*.config.toml") if is_legacy(p))


def codex_launch_catalog(model: AgentModel, version: str) -> Path | None:
    """
    Write a model catalog for a one-shot launch, so Codex knows the model's
    limits instead of falling back to generic metadata.  It lives in our cache
    directory, not in the user's Codex configuration.  None if unavailable.
    """
    cache = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache")
    directory = cache / "alcf-ai" / f"codex-{version}"
    upstream_path = directory / "upstream.json"
    try:
        try:
            cached = _load_json(upstream_path)
        except ConfigLoadError:
            cached = {}
        if "catalog" not in cached:
            catalog, prompt = fetch_codex_catalog(version)
            cached = {"catalog": catalog, "prompt": prompt}
            _write_generated_json(upstream_path, cached)
        path = directory / f"{slugify(model.id)}.json"
        _write_generated_json(
            path,
            build_codex_catalog(cached["catalog"], cached["prompt"], model, version),
        )
        return path
    except (httpx.HTTPError, OSError, ValueError, KeyError) as err:
        logger.warning(f"Launching without a Codex model catalog: {err}")
        return None


def _toml_string(value: str) -> str:
    """Render a Python string as a TOML basic string."""
    return tomlkit.string(value).as_string()


def codex_launch(
    base_url: str,
    api_key: str,
    model: AgentModel,
    *,
    version: str | None = None,
    provider_id: str | None = None,
    deployment: str | None = None,
    catalog_path: Path | None = None,
) -> tuple[dict[str, str], list[str]]:
    """Build one-shot Codex settings, leaving existing config files untouched."""
    version = version or codex_version()
    if _version_tuple(version) > (0, 94, 0) and not model.supports_responses:
        raise typer.BadParameter(
            f"{model.id!r} does not support the Responses API required by "
            "this Codex version",
            param_hint="--default-model",
        )
    responses = model.supports_responses
    base_provider_id = provider_id or PROVIDER_KEY
    provider = base_provider_id if responses else f"{base_provider_id}-chat"
    wire_api = "responses" if responses else "chat"
    provider_name = (
        PROVIDER_NAME if responses else f"{PROVIDER_NAME} (Chat Completions)"
    )
    provider_path = tomlkit.key(["model_providers", provider]).as_string()
    try:
        existing_provider = (
            _load_toml(_codex_home() / "config.toml")
            .get("model_providers", {})
            .get(provider, {})
        )
    except ConfigLoadError:
        existing_provider = {}
    overrides = {
        "model_provider": _toml_string(provider),
        f"{provider_path}.name": _toml_string(provider_name),
        f"{provider_path}.base_url": _toml_string(route_url(base_url, deployment)),
        f"{provider_path}.wire_api": _toml_string(wire_api),
    }
    if not (
        _version_tuple(version) >= _CODEX_AUTH_COMMAND_VERSION
        and "auth" in existing_provider
    ):
        overrides[f"{provider_path}.env_key"] = _toml_string("ALCF_API_KEY")
    if model.context_window:
        overrides["model_context_window"] = str(model.context_window)
    if catalog_path is not None:
        overrides["model_catalog_json"] = _toml_string(str(catalog_path))

    args = ["--model", model.id]
    for key, value in overrides.items():
        args.extend(["--config", f"{key}={value}"])
    env = {
        "ALCF_API_KEY": api_key,
    }
    return env, args


# --- claude -----------------------------------------------------------------------


def claude_profile_path(profile: str) -> Path:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", profile):
        raise typer.BadParameter(
            "Profile names must start with a letter or number and contain only "
            "letters, numbers, dots, underscores, and hyphens",
            param_hint="--profile",
        )
    return Path.home() / ".claude" / "profiles" / f"{profile}.json"


def claude_environment(
    base_url: str,
    api_key: str,
    default: AgentModel,
    *,
    deployment: str | None = None,
) -> dict[str, str]:
    """Build isolated Claude Code environment overrides for one model."""
    env = {
        # Claude Code appends /v1/messages.
        "ANTHROPIC_BASE_URL": route_url(base_url, deployment).removesuffix("/v1"),
        "ANTHROPIC_AUTH_TOKEN": api_key,
        "ANTHROPIC_MODEL": default.id,
        "ANTHROPIC_DEFAULT_OPUS_MODEL": default.id,
        "ANTHROPIC_DEFAULT_SONNET_MODEL": default.id,
        "ANTHROPIC_DEFAULT_HAIKU_MODEL": default.id,
    }
    # Claude Code assumes a 200k window for models it doesn't know.
    if default.context_window:
        env["CLAUDE_CODE_MAX_CONTEXT_TOKENS"] = str(default.context_window)
    return env


def configure_claude(
    base_url: str,
    api_key: str,
    models: list[AgentModel],
    *,
    token_helper: list[str] | None = None,
    profile: str | None = "alcf",
    replace_default: bool = False,
) -> Path:
    """
    Point Claude Code at the federated Anthropic Messages route, with the
    first of ``models`` as the default for every model tier.

    By default a reusable ``alcf`` profile is written; use ``profile=None`` to
    update the base settings. Claude Code uses its native
    ``X-Claude-Code-Session-Id`` header for session affinity.
    """
    path = (
        claude_profile_path(profile)
        if profile is not None
        else Path.home() / ".claude" / "settings.json"
    )
    config = _load_json(path)
    default = models[0]

    env = config.setdefault("env", {})
    environment = claude_environment(base_url, api_key, default)
    preserve_default = not replace_default and bool(env.get("ANTHROPIC_MODEL"))
    if preserve_default:
        for key in (
            "ANTHROPIC_MODEL",
            "ANTHROPIC_DEFAULT_OPUS_MODEL",
            "ANTHROPIC_DEFAULT_SONNET_MODEL",
            "ANTHROPIC_DEFAULT_HAIKU_MODEL",
            "CLAUDE_CODE_MAX_CONTEXT_TOKENS",
        ):
            environment.pop(key, None)
    env.update(environment)
    if not preserve_default and not default.context_window:
        env.pop("CLAUDE_CODE_MAX_CONTEXT_TOKENS", None)
    if token_helper:
        env.pop("ANTHROPIC_AUTH_TOKEN", None)
        config["apiKeyHelper"] = shlex.join(token_helper)
    else:
        config.pop("apiKeyHelper", None)

    _write_json(path, config)
    return path


def aider_environment(
    base_url: str,
    api_key: str,
    model: AgentModel,
    *,
    deployment: str | None = None,
) -> dict[str, str]:
    """Build one-shot Aider environment overrides for the gateway route."""
    return {
        "OPENAI_API_BASE": route_url(base_url, deployment),
        "OPENAI_API_KEY": api_key,
        "AIDER_MODEL": f"openai/{model.id}",
    }


class Configurator(Protocol):
    def __call__(
        self,
        base_url: str,
        api_key: str,
        models: list[AgentModel],
        *,
        token_helper: list[str] | None = None,
        replace_default: bool = False,
    ) -> Path: ...


CONFIGURATORS: dict[str, Configurator] = {
    "opencode": configure_opencode,
    "pi": configure_pi,
    "codex": configure_codex,
    "claude": configure_claude,
}
