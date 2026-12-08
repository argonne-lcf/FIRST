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
from collections import defaultdict
from contextvars import ContextVar
from datetime import datetime
from pathlib import Path
from typing import Annotated, Any, Literal

import httpx
import tomlkit
import typer
from alcf_tokens.auth import get_access_token
from click.core import ParameterSource
from httpx import URL
from tomlkit.exceptions import TOMLKitError

from .client import INFERENCE_SERVICE, InferenceClient

logger = logging.getLogger(__name__)

cli = typer.Typer(no_args_is_help=True)

_AUTO_APPROVE_OVERWRITES: ContextVar[bool] = ContextVar(
    "auto_approve_overwrites", default=False
)
DEFAULT_MODEL = "mistral-large-4"
DEFAULT_CLUSTER = "tara"


def default_model_name() -> str:
    """The user's model override, or the shared Tara-backed default."""
    return os.environ.get("ALCF_AI_MODEL") or DEFAULT_MODEL


DEFAULT_CAPABILITIES: dict[str, Any] = {
    "api_protocols": ["chat_completions"],
    "context_window_tokens": 65536,
    "input_modalities": ["text"],
}

# Prefix for provider IDs generated for opencode and pi.
PROVIDER_PREFIX = "alcf-inference-service-"


class ConfigLoadError(RuntimeError):
    """An existing agent config file could not be read or parsed."""

    def __init__(self, path: Path, reason: object) -> None:
        super().__init__(
            f"Refusing to modify {path}: the existing file could not be loaded "
            f"({reason}). Fix or move it aside, then re-run this command."
        )
        self.path = path


def _load_json_config(path: Path) -> dict[str, Any]:
    try:
        with path.open() as f:
            config = json.load(f)
    except FileNotFoundError:
        return {}
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as err:
        raise ConfigLoadError(path, err) from err
    if not isinstance(config, dict):
        raise ConfigLoadError(path, "top-level value is not a JSON object")
    return config


def _load_toml_config(path: Path) -> tomlkit.TOMLDocument:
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


def _write_config_file(path: Path, content: str) -> None:
    """
    Atomically write ``content`` to ``path``.

    If the file already exists with different contents, a copy is first saved
    alongside it as ``<name>.bak.<timestamp>``.
    """
    # Write through symlinks (e.g. dotfile managers) rather than replacing them.
    target = path.resolve()
    target.parent.mkdir(exist_ok=True, parents=True)

    try:
        existing: bytes | None = target.read_bytes()
    except FileNotFoundError:
        existing = None
    if existing == content.encode():
        return
    if existing is not None:
        _confirm_overwrite(path)
        timestamp = datetime.now().strftime("%Y%m%d-%H%M%S")
        backup = target.with_name(f"{target.name}.bak.{timestamp}")
        shutil.copy2(target, backup)
        logger.info(f"Backed up {path} to {backup}")

    fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(content)
        if existing is not None:
            shutil.copymode(target, tmp)
        os.replace(tmp, target)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise


def _write_json_config(path: Path, config: dict[str, Any]) -> None:
    _write_config_file(path, json.dumps(config, indent=2) + "\n")


def _write_toml_config(path: Path, config: tomlkit.TOMLDocument) -> None:
    _write_config_file(path, tomlkit.dumps(config).rstrip() + "\n")


def _group_by_framework(
    models: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for m in models:
        if framework := m.get("framework"):
            groups[framework].append(m)
    return dict(groups)


def _select_model(client: InferenceClient, cluster: str, model: str) -> dict[str, Any]:
    for model_info in client.list_models(cluster):
        if model_info.get("id") == model and model_info.get("framework"):
            return model_info
    raise typer.BadParameter(
        f"{model!r} is not available on cluster {cluster!r}",
        param_hint="--default-model",
    )


def _provider_key(
    cluster_name: str, framework: str, provider_prefix: str = PROVIDER_PREFIX
) -> str:
    return f"{provider_prefix}{cluster_name}-{framework}"


def _validate_provider_prefix(provider_prefix: str) -> None:
    if not provider_prefix:
        raise typer.BadParameter(
            "Provider prefix must not be empty", param_hint="--provider-prefix"
        )
    if "/" in provider_prefix or any(char.isspace() for char in provider_prefix):
        raise typer.BadParameter(
            "Provider prefix must not contain whitespace or '/'",
            param_hint="--provider-prefix",
        )


def _provider_name(cluster_name: str, framework: str) -> str:
    return (
        f"ALCF Inference Service ({cluster_name.title()}, "
        f"{'vLLM' if framework == 'vllm' else 'Direct API'})"
    )


def _token_helper_command() -> list[str] | None:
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


# npm package (alcf-ai-opencode-plugin) that injects a refreshed token.
OPENCODE_PLUGIN_PACKAGE = "alcf-ai-opencode-plugin"


def _opencode_plugin_options(
    token_helper: list[str], provider_prefix: str
) -> dict[str, Any]:
    options: dict[str, Any] = {"tokenHelper": token_helper}
    if provider_prefix != PROVIDER_PREFIX:
        options["providerIdPattern"] = f"{re.escape(provider_prefix)}.*"
    return options


def _opencode_plugin_id(entry: Any) -> str:
    """
    Return the npm package name of an opencode plugin entry.
    """
    if isinstance(entry, str):
        package = entry
    elif isinstance(entry, list):
        package = entry[0] if entry else ""
    else:
        package = entry.get("package", "")

    return re.sub(r"@[\w.\-+]+$", "", str(package))


def _clear_opencode_plugin_cache() -> None:
    """
    Drop opencode's cached copy of the plugin so it installs the current release.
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


def _merge_capabilities(model: dict[str, Any]) -> dict[str, Any]:
    """
    Merge the model's reported capabilities with DEFAULT_CAPABILITIES.
    """
    caps = dict(DEFAULT_CAPABILITIES)
    caps.update(model.get("capabilities") or {})

    # Every capability that list_models(<cluster>) can return for API-backed
    # models. vLLM-backed deployments (e.g. sophia) report the same capability
    # fields at the top level (max_model_len, max_num_seqs,
    # enable_auto_tool_choice, tool_call_parser, reasoning_parser) instead of a
    # ``capabilities`` sub-object.
    if "max_model_len" in model:
        caps["context_window_tokens"] = model["max_model_len"]
    if "max_num_seqs" in model:
        caps["max_num_seqs"] = model["max_num_seqs"]
    if model.get("enable_auto_tool_choice") or model.get("tool_call_parser"):
        caps.setdefault("tool_calling", {})["supported"] = True
    if model.get("reasoning_parser"):
        caps.setdefault("reasoning", {})["supported"] = True

    return caps


def _codex_version() -> str:
    """Return the installed Codex CLI version (e.g. "0.149.1")."""
    codex = shutil.which("codex")
    if codex is None:
        raise RuntimeError("codex CLI is not installed")
    output = subprocess.check_output([codex, "--version"], text=True).strip()
    return output.rsplit(maxsplit=1)[-1].lstrip("v")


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


def _require_codex_profile_version(version: str) -> None:
    if tuple(map(int, version.split("-")[0].split("."))) < (0, 134, 0):
        raise typer.BadParameter(
            f"Codex {version} does not support external profiles; "
            "upgrade to Codex >= 0.134.0",
            param_hint="--profile",
        )


def _fetch_catalog_and_prompt(version: str) -> tuple[str, str]:
    """Fetch the upstream catalog/prompt matching the Codex version."""
    base = f"https://raw.githubusercontent.com/openai/codex/rust-v{version}/codex-rs/models-manager"
    with httpx.Client(timeout=httpx.Timeout(60)) as client:
        resp = client.get(f"{base}/models.json")
        resp.raise_for_status()
        catalog = resp.text
        resp = client.get(f"{base}/prompt.md")
        resp.raise_for_status()
        prompt = resp.text
    return catalog, prompt


def _build_codex_catalog(
    upstream: dict[str, Any],
    prompt_text: str,
    *,
    slug: str,
    display_name: str,
    description: str,
    context_window: int,
    input_modalities: list[str],
    version: str,
) -> dict[str, Any]:
    """Clone a version-matched upstream entry and adapt it to a served model."""
    template = next(
        (m for m in upstream["models"] if m.get("slug") == "gpt-5.4"),
        upstream["models"][0],
    )
    entry = copy.deepcopy(template)
    entry.update(
        {
            "slug": slug,
            "display_name": display_name,
            "description": description,
            "visibility": "list",
            "supported_in_api": True,
            "priority": 0,
            "minimal_client_version": version,
            "availability_nux": None,
            "upgrade": None,
            "context_window": context_window,
            "max_context_window": context_window,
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
            "apply_patch_tool_type": None,
            "supports_search_tool": False,
            "web_search_tool_type": "text",
            "experimental_supported_tools": [],
            "input_modalities": input_modalities,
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
    if "supports_parallel_tool_calls" in entry:
        entry["supports_parallel_tool_calls"] = False
    if "node_repl_disabled" in entry:
        entry["node_repl_disabled"] = True
    if "node_repl_auto_review_required" in entry:
        entry["node_repl_auto_review_required"] = False
    return {"models": [entry]}


def generate_codex_model_configs(
    model_infos: dict[str, list[dict[str, Any]]],
    version: str,
    providers: dict[str, Any] | None = None,
    provider_prefix: str = PROVIDER_PREFIX,
) -> dict[tuple[str, str], Path]:
    """Build Codex model catalogs and per-model config files for exposed models."""
    _CODEX_HOME = _codex_home()
    _CODEX_CATALOG_DIR = _CODEX_HOME / "catalogs"
    catalog_paths: dict[tuple[str, str], Path] = {}

    try:
        upstream, prompt_text = _fetch_catalog_and_prompt(version)
        template = json.loads(upstream)
    except (httpx.HTTPError, OSError, ValueError) as err:
        logger.warning(f"Skipping codex model catalog generation: {err}")
        return {}

    for cluster_name, models in model_infos.items():
        for framework, group in _group_by_framework(models).items():
            protocols = [
                p
                for m in group
                if (pl := _merge_capabilities(m).get("api_protocols"))
                for p in pl
            ]
            if (
                tuple(map(int, version.split("-")[0].split("."))) > (0, 94, 0)
                and "responses" not in protocols
            ):
                continue
            provider_key = _provider_key(cluster_name, framework, provider_prefix)
            for model in group:
                caps = _merge_capabilities(model)
                if (
                    (slug := model.get("id"))
                    and (ctx := caps.get("context_window_tokens"))
                    and (name := model.get("display_name"))
                ):
                    # Codex's catalog accepts only text/image/audio modalities.
                    input_modalities = [
                        m
                        for m in dict.fromkeys(caps.get("input_modalities") or [])
                        if m in ("text", "image", "audio")
                    ]
                    catalog_path = _CODEX_CATALOG_DIR / f"{slug.replace('/', '-')}.json"
                    catalog = _build_codex_catalog(
                        template,
                        prompt_text,
                        slug=slug,
                        display_name=name,
                        description=f"{slug} served through ALCF {cluster_name.title()}",
                        context_window=ctx,
                        input_modalities=input_modalities or ["text"],
                        version=version,
                    )
                    _write_json_config(catalog_path, catalog)
                    catalog_paths[(provider_key, slug)] = catalog_path
                    logger.info(f"Created {catalog_path} for Codex {version}")

                    profile_path = (
                        _CODEX_HOME
                        / f"alcf-{cluster_name}-{slug.replace('/', '-')}.config.toml"
                    )
                    profile = tomlkit.TOMLDocument()
                    profile["model_provider"] = provider_key
                    profile["model"] = slug
                    if providers is not None:
                        profile["model_providers"] = {
                            provider_key: copy.deepcopy(providers[provider_key])
                        }
                    profile["model_catalog_json"] = str(catalog_path)
                    _write_toml_config(profile_path, profile)
                    logger.info(f"Created {profile_path}")
    return catalog_paths


def _edit_opencode_v1(
    config: dict[str, Any],
    base_url: URL,
    api_key: str,
    model_infos: dict[str, list[dict[str, Any]]],
    provider_prefix: str = PROVIDER_PREFIX,
) -> None:
    token_helper = _token_helper_command()
    providers = config.get("provider", {})
    for cluster_name, models in model_infos.items():
        for framework, group in _group_by_framework(models).items():
            entries = {}
            for model in group:
                caps = _merge_capabilities(model)
                entry = {}

                if name := model.get("display_name"):
                    entry["name"] = name

                entry["timeout"] = False

                if ctx := caps.get("context_window_tokens"):
                    entry["limit"] = {
                        "context": ctx,
                        "output": 0,
                    }

                if inputs := caps.get("input_modalities"):
                    entry["modalities"] = {"input": inputs}

                if caps.get("tool_calling", {}).get("supported", False):
                    entry["tool_call"] = True

                if reasoning := caps.get("reasoning"):
                    if reasoning.get("supported", False):
                        entry["reasoning"] = True

                    if (effort := reasoning.get("default_effort")) and (
                        lvls := reasoning.get("effort_levels")
                    ):
                        entry.setdefault("options", {})["reasoningEffort"] = effort
                        entry["variants"] = {
                            lvl: {"reasoningEffort": lvl} for lvl in lvls
                        }

                    if reasoning.get("separate_output", False):
                        entry["interleaved"] = {"field": "reasoning"}

                if m_id := model.get("id"):
                    entries[m_id] = entry

            providers[_provider_key(cluster_name, framework, provider_prefix)] = {
                "name": _provider_name(cluster_name, framework),
                "npm": "@ai-sdk/openai-compatible",
                "options": {
                    "baseURL": f"{base_url}{cluster_name}/{framework}/v1",
                    "apiKey": "alcf-ai-auto-refresh" if token_helper else api_key,
                    "headers": {
                        "X-ALCF-Session-ID": "{env:ALCF_SESSION_ID}",
                    },
                },
                "models": entries,
            }

    config["provider"] = providers

    # opencode installs this npm plugin itself; it injects a refreshed token.
    plugins = [
        p
        for p in config.get("plugin", [])
        if _opencode_plugin_id(p) != OPENCODE_PLUGIN_PACKAGE
    ]
    if token_helper:
        plugins.append(
            [
                OPENCODE_PLUGIN_PACKAGE,
                _opencode_plugin_options(token_helper, provider_prefix),
            ]
        )
    config["plugin"] = plugins


def _edit_opencode_v2(
    config: dict[str, Any],
    base_url: URL,
    api_key: str,
    model_infos: dict[str, list[dict[str, Any]]],
    provider_prefix: str = PROVIDER_PREFIX,
) -> None:
    token_helper = _token_helper_command()
    providers = config.get("providers", {})
    for cluster_name, models in model_infos.items():
        for framework, group in _group_by_framework(models).items():
            entries = {}
            for model in group:
                caps = _merge_capabilities(model)
                entry: dict[str, Any] = {}

                if name := model.get("display_name"):
                    entry["name"] = name

                capabilities: dict[str, Any] = {
                    "tools": bool(caps.get("tool_calling", {}).get("supported")),
                }
                if inputs := caps.get("input_modalities"):
                    capabilities["input"] = inputs

                if reasoning := caps.get("reasoning"):
                    if reasoning.get("supported", False):
                        controls: dict[str, Any] = {"supported": True}
                        if lvls := reasoning.get("effort_levels"):
                            controls["effort"] = lvls
                        capabilities["reasoning"] = controls

                    if effort := reasoning.get("default_effort"):
                        entry.setdefault("settings", {})["reasoningEffort"] = effort

                    if reasoning.get("separate_output", False):
                        entry.setdefault("compatibility", {})["reasoningField"] = (
                            "reasoning"
                        )

                entry["capabilities"] = capabilities

                if ctx := caps.get("context_window_tokens"):
                    entry["limit"] = {"context": ctx}

                if m_id := model.get("id"):
                    entries[m_id] = entry

            providers[_provider_key(cluster_name, framework, provider_prefix)] = {
                "name": _provider_name(cluster_name, framework),
                "package": "@opencode/ai/providers/openai-compatible",
                "settings": {
                    "baseURL": f"{base_url}{cluster_name}/{framework}/v1",
                    "apiKey": "alcf-ai-auto-refresh" if token_helper else api_key,
                    "headerTimeout": False,
                    "chunkTimeout": False,
                },
                "headers": {
                    "X-ALCF-Session-ID": "{env:ALCF_SESSION_ID}",
                },
                "models": entries,
            }

    legacy_providers = config.get("provider")
    if isinstance(legacy_providers, dict):
        for key in [k for k in legacy_providers if k.startswith(PROVIDER_PREFIX)]:
            del legacy_providers[key]
        if not legacy_providers:
            del config["provider"]

    config["providers"] = providers

    # opencode installs this npm plugin itself; it injects a refreshed token.
    plugins = [
        p
        for p in config.get("plugins", [])
        if _opencode_plugin_id(p) != OPENCODE_PLUGIN_PACKAGE
    ]
    if token_helper:
        plugins.append(
            {
                "package": OPENCODE_PLUGIN_PACKAGE,
                "options": _opencode_plugin_options(token_helper, provider_prefix),
            }
        )
    config["plugins"] = plugins

    legacy_plugins = config.get("plugin")
    if isinstance(legacy_plugins, list):
        kept = [
            p
            for p in legacy_plugins
            if _opencode_plugin_id(p) != OPENCODE_PLUGIN_PACKAGE
        ]
        if kept:
            config["plugin"] = kept
        else:
            del config["plugin"]


def _opencode_supports_v2() -> bool:
    try:
        opencode = shutil.which("opencode")
        if opencode is None:
            raise RuntimeError("opencode CLI is not installed")
        output = subprocess.check_output([opencode, "--version"], text=True).strip()
        match = re.search(r"\d+(?:\.\d+)+", output)
        if match is None:
            raise ValueError(f"unrecognized version output: {output!r}")
        return tuple(map(int, match.group().split("."))) >= (2,)
    except (OSError, RuntimeError, subprocess.SubprocessError, ValueError) as err:
        logger.warning(
            f"Could not detect the installed opencode version ({err}); using "
            "the V1 configuration schema, which OpenCode 2 also reads."
        )
        return False


def edit_opencode(
    base_url: URL,
    api_key: str,
    model_infos: dict[str, list[dict[str, Any]]],
    provider_prefix: str = PROVIDER_PREFIX,
) -> None:
    path = Path.home() / ".config" / "opencode" / "opencode.jsonc"
    config = _load_json_config(path)

    if _opencode_supports_v2():
        _edit_opencode_v2(config, base_url, api_key, model_infos, provider_prefix)
    else:
        _edit_opencode_v1(config, base_url, api_key, model_infos, provider_prefix)

    _write_json_config(path, config)
    _clear_opencode_plugin_cache()

    logger.info(f"Updated configuration at {path}")


def _opencode_environment(
    base_url: URL,
    api_key: str,
    cluster: str,
    model_info: dict[str, Any],
    provider_prefix: str = PROVIDER_PREFIX,
) -> dict[str, str]:
    config: dict[str, Any] = {}
    model_infos = {cluster: [model_info]}
    if _opencode_supports_v2():
        _edit_opencode_v2(config, base_url, api_key, model_infos, provider_prefix)
    else:
        _edit_opencode_v1(config, base_url, api_key, model_infos, provider_prefix)

    provider = _provider_key(cluster, model_info["framework"], provider_prefix)
    config["model"] = f"{provider}/{model_info['id']}"
    return {"OPENCODE_CONFIG_CONTENT": json.dumps(config)}


def edit_pi(
    base_url: URL,
    api_key: str,
    model_infos: dict[str, list[dict[str, Any]]],
    provider_prefix: str = PROVIDER_PREFIX,
) -> None:
    path = Path.home() / ".pi" / "agent" / "models.json"
    config = _load_json_config(path)

    providers = config.get("providers", {})
    for cluster_name, models in model_infos.items():
        for framework, group in _group_by_framework(models).items():
            entries = []
            for model in group:
                caps = _merge_capabilities(model)
                entry = {}

                if m_id := model.get("id"):
                    entry["id"] = m_id
                else:
                    continue

                if name := model.get("display_name"):
                    entry["name"] = name

                if protocols := caps.get("api_protocols"):
                    entry["api"] = (
                        "openai-responses"
                        if "responses" in protocols
                        else "openai-completions"
                    )

                if ctx := caps.get("context_window_tokens"):
                    entry["contextWindow"] = ctx

                if inputs := caps.get("input_modalities"):
                    # pi's models.json schema knows only text/image
                    supported = [
                        m for m in dict.fromkeys(inputs) if m in ("text", "image")
                    ]
                    if supported:
                        entry["input"] = supported

                if reasoning := caps.get("reasoning"):
                    if reasoning.get("supported", False):
                        entry["reasoning"] = True

                    if lvls := reasoning.get("effort_levels"):
                        entry["thinkingLevelMap"] = {
                            lvl: lvl if lvl in lvls else None
                            for lvl in (
                                "minimal",
                                "low",
                                "medium",
                                "high",
                                "xhigh",
                                "max",
                            )
                        }
                        entry.setdefault("compat", {})["supportsReasoningEffort"] = True

                entries.append(entry)

            providers[_provider_key(cluster_name, framework, provider_prefix)] = {
                "baseUrl": f"{base_url}{cluster_name}/{framework}/v1",
                "api": "openai-completions",
                "apiKey": f"!{shlex.join(token_helper)}"
                if (token_helper := _token_helper_command())
                else api_key,
                # pi resolves "$VAR" headers strictly (errors when unset), so
                # expand the session id in a shell that supplies a default.
                "headers": {
                    "X-ALCF-Session-ID": "!echo ${ALCF_SESSION_ID:-default}",
                },
                "compat": {
                    "supportsDeveloperRole": False,
                },
                "models": entries,
            }

    config["providers"] = providers

    _write_json_config(path, config)

    logger.info(f"Updated configuration at {path}")


def edit_codex(
    base_url: URL,
    api_key: str,
    model_infos: dict[str, list[dict[str, Any]]],
    default_model: str,
    default_cluster: str,
    profile: str | None = "alcf",
    provider_prefix: str = PROVIDER_PREFIX,
) -> None:
    path = (
        _codex_profile_path(profile)
        if profile is not None
        else _codex_home() / "config.toml"
    )

    try:
        version = _codex_version()
    except (OSError, RuntimeError, subprocess.SubprocessError) as err:
        typer.echo(f"Could not detect Codex version: {err}", err=True)
        raise typer.Exit(1) from err

    version_tuple = tuple(map(int, version.split("-")[0].split(".")))
    if profile is not None:
        _require_codex_profile_version(version)
    config = _load_toml_config(path)
    # Command-based provider auth (auto token refresh) requires codex >= 0.118.0.
    supports_auth_command = version_tuple >= (0, 118, 0)
    if (token_helper := _token_helper_command()) and not supports_auth_command:
        logger.warning(
            f"Codex {version} does not support provider auth commands; the "
            "embedded token will not auto-refresh. Upgrade to codex >= 0.118.0."
        )

    providers = config.get("model_providers", {})
    for cluster_name, models in model_infos.items():
        for framework, group in _group_by_framework(models).items():
            protocols = [
                p
                for m in group
                if (pl := _merge_capabilities(m).get("api_protocols"))
                for p in pl
            ]
            if version_tuple > (0, 94, 0):
                if "responses" not in protocols:
                    continue
                wire_api = "responses"
            else:
                wire_api = "responses" if "responses" in protocols else "chat"

            env_http_headers = tomlkit.inline_table()
            env_http_headers["X-ALCF-Session-ID"] = "ALCF_SESSION_ID"
            provider: dict[str, Any] = {
                "name": _provider_name(cluster_name, framework),
                "base_url": f"{base_url}{cluster_name}/{framework}/v1",
                "wire_api": wire_api,
                "env_http_headers": env_http_headers,
            }
            if token_helper and supports_auth_command:
                provider["auth"] = {
                    "command": token_helper[0],
                    "args": token_helper[1:],
                }
            else:
                provider["experimental_bearer_token"] = api_key
            providers[_provider_key(cluster_name, framework, provider_prefix)] = (
                provider
            )

    config["model_providers"] = providers

    # Pick a default model only when the user hasn't already configured one;
    # never override an existing model/model_provider selection.
    config.setdefault("model", default_model)
    config.setdefault(
        "model_provider", _provider_key(default_cluster, "api", provider_prefix)
    )

    catalog_paths = generate_codex_model_configs(
        model_infos, version, providers, provider_prefix
    )
    if catalog_path := catalog_paths.get((config["model_provider"], config["model"])):
        config["model_catalog_json"] = str(catalog_path)

    _write_toml_config(path, config)

    if profile is None:
        logger.info(f"Updated configuration at {path}")
    else:
        logger.info(f"Updated Codex profile at {path}")
        logger.info(f"Load it with `alcf-ai agent run codex --profile {profile}`")


def _toml_string(value: str) -> str:
    """Render a Python string as a TOML basic string."""
    return tomlkit.string(value).as_string()


def _codex_launch(
    base_url: URL,
    api_key: str,
    cluster: str,
    model_info: dict[str, Any],
    provider_prefix: str = PROVIDER_PREFIX,
) -> tuple[dict[str, str], list[str]]:
    version = _codex_version()
    version_tuple = tuple(map(int, version.split("-")[0].split(".")))
    capabilities = _merge_capabilities(model_info)
    protocols = capabilities.get("api_protocols", [])
    if version_tuple > (0, 94, 0):
        if "responses" not in protocols:
            raise typer.BadParameter(
                f"{model_info['id']!r} does not support the Responses API "
                "required by this Codex version",
                param_hint="--default-model",
            )
        wire_api = "responses"
    else:
        wire_api = "responses" if "responses" in protocols else "chat"

    framework = model_info["framework"]
    provider = _provider_key(cluster, framework, provider_prefix)
    provider_path = tomlkit.key(["model_providers", provider]).as_string()
    overrides = {
        "model_provider": _toml_string(provider),
        f"{provider_path}.name": _toml_string(_provider_name(cluster, framework)),
        f"{provider_path}.base_url": _toml_string(
            f"{base_url}{cluster}/{framework}/v1"
        ),
        f"{provider_path}.wire_api": _toml_string(wire_api),
        f"{provider_path}.env_key": _toml_string("ALCF_API_KEY"),
        f"{provider_path}.env_http_headers": (
            '{"X-ALCF-Session-ID"="ALCF_SESSION_ID"}'
        ),
    }
    if context_window := capabilities.get("context_window_tokens"):
        overrides["model_context_window"] = str(context_window)

    args = ["--model", str(model_info["id"])]
    for key, value in overrides.items():
        args.extend(["--config", f"{key}={value}"])
    env = {
        "ALCF_API_KEY": api_key,
        "ALCF_SESSION_ID": os.environ.get("ALCF_SESSION_ID", "default"),
    }
    return env, args


def _aider_environment(
    base_url: URL,
    api_key: str,
    cluster: str,
    model_info: dict[str, Any],
) -> dict[str, str]:
    framework = model_info["framework"]
    return {
        "OPENAI_API_BASE": f"{base_url}{cluster}/{framework}/v1",
        "OPENAI_API_KEY": api_key,
        "AIDER_MODEL": f"openai/{model_info['id']}",
    }


def _claude_environment(
    base_url: URL,
    api_key: str,
    default_model: str,
    default_cluster: str,
    model_info: dict[str, Any] | None = None,
) -> dict[str, str]:
    env = {
        "ANTHROPIC_BASE_URL": f"{base_url}{default_cluster}/api",
        "ANTHROPIC_AUTH_TOKEN": api_key,
        "ANTHROPIC_MODEL": default_model,
        "ANTHROPIC_DEFAULT_OPUS_MODEL": default_model,
        "ANTHROPIC_DEFAULT_SONNET_MODEL": default_model,
        "ANTHROPIC_DEFAULT_HAIKU_MODEL": default_model,
    }
    if model_info is not None:
        capabilities = model_info.get("capabilities") or {}
        context_window = capabilities.get("context_window_tokens") or model_info.get(
            "max_model_len"
        )
        if context_window:
            env["CLAUDE_CODE_MAX_CONTEXT_TOKENS"] = str(context_window)
    return env


def _claude_profile_path(profile: str) -> Path:
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", profile):
        raise typer.BadParameter(
            "Profile names must start with a letter or number and contain only "
            "letters, numbers, dots, underscores, and hyphens",
            param_hint="--profile",
        )
    return Path.home() / ".claude" / "profiles" / f"{profile}.json"


def edit_claude(
    base_url: URL,
    api_key: str,
    default_model: str,
    default_cluster: str,
    profile: str | None = "alcf",
    model_info: dict[str, Any] | None = None,
) -> None:
    path = (
        _claude_profile_path(profile)
        if profile is not None
        else Path.home() / ".claude" / "settings.json"
    )
    config = _load_json_config(path)

    env = config.get("env", {})
    env.update(
        _claude_environment(
            base_url, api_key, default_model, default_cluster, model_info
        )
    )
    if token_helper := _token_helper_command():
        env.pop("ANTHROPIC_AUTH_TOKEN", None)
        config["apiKeyHelper"] = shlex.join(token_helper)
    else:
        config.pop("apiKeyHelper", None)
    config["env"] = env

    _write_json_config(path, config)

    if profile is None:
        logger.info(f"Updated configuration at {path}")
    else:
        logger.info(f"Updated Claude profile at {path}")
        logger.info(f"Load it with `alcf-ai agent run claude --profile {profile}`")


def _is_default_parameter(ctx: typer.Context, name: str) -> bool:
    """Compare across Typer's vendored and Click's external ParameterSource enums."""
    source = ctx.get_parameter_source(name)
    return source is None or source.name == ParameterSource.DEFAULT.name


@cli.command(
    context_settings={
        "allow_extra_args": True,
        "ignore_unknown_options": True,
    }
)
def run(
    ctx: typer.Context,
    agent: Annotated[Literal["claude", "opencode", "codex", "aider"], typer.Argument()],
    model: Annotated[
        str | None,
        typer.Option(
            "--default-model",
            "-m",
            help="Model for the agent (default: $ALCF_AI_MODEL or mistral-large-4)",
        ),
    ] = None,
    cluster: Annotated[
        str,
        typer.Option(
            "--default-cluster",
            "-c",
            help="Cluster serving the model",
        ),
    ] = DEFAULT_CLUSTER,
    provider_prefix: Annotated[
        str,
        typer.Option(
            "--provider-prefix",
            help="Prefix for generated provider IDs (include any trailing separator)",
        ),
    ] = PROVIDER_PREFIX,
    profile: Annotated[
        str | None,
        typer.Option(
            "--profile",
            help="Load a Claude or Codex settings profile instead of one-off overrides",
        ),
    ] = None,
) -> None:
    """Run an agent with ALCF configuration, without editing config files.

    Additional arguments after ``--`` are forwarded to the agent.
    """
    if agent not in ("opencode", "codex"):
        if ctx.get_parameter_source("provider_prefix") != ParameterSource.DEFAULT:
            raise typer.BadParameter(
                "--provider-prefix is only supported for OpenCode and Codex",
                param_hint="--provider-prefix",
            )
    else:
        _validate_provider_prefix(provider_prefix)
    from .cli import _get_client

    client = _get_client()
    if profile is not None:
        if agent not in ("claude", "codex"):
            raise typer.BadParameter(
                "Profiles are only supported for Claude and Codex",
                param_hint="--profile",
            )
        if any(not _is_default_parameter(ctx, name) for name in ("model", "cluster")):
            raise typer.BadParameter(
                "--profile cannot be combined with --default-model or "
                "--default-cluster; configure the profile to change its model",
                param_hint="--profile",
            )
        if (
            agent == "codex"
            and ctx.get_parameter_source("provider_prefix") != ParameterSource.DEFAULT
        ):
            raise typer.BadParameter(
                "--profile cannot be combined with --provider-prefix. "
                "Configure the profile to change its provider prefix",
                param_hint="--provider-prefix",
            )
    model = model or default_model_name()

    env = os.environ.copy()
    launch_args: list[str] = []
    match agent:
        case "claude":
            if profile is not None:
                profile_path = _claude_profile_path(profile)
                if not profile_path.is_file():
                    raise typer.BadParameter(
                        f"Claude profile {profile!r} does not exist at {profile_path}; "
                        f"run `alcf-ai agent configure claude --profile {profile}` first",
                        param_hint="--profile",
                    )
                launch_args = ["--settings", str(profile_path)]
            else:
                model_info = _select_model(client, cluster, model)
                api_key = get_access_token(INFERENCE_SERVICE)
                env.update(
                    _claude_environment(
                        client.base_url, api_key, model, cluster, model_info
                    )
                )
        case "opencode":
            model_info = _select_model(client, cluster, model)
            env.update(
                _opencode_environment(
                    client.base_url,
                    get_access_token(INFERENCE_SERVICE),
                    cluster,
                    model_info,
                    provider_prefix,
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
                    _require_codex_profile_version(_codex_version())
                    launch_args = ["--profile", profile]
                else:
                    model_info = _select_model(client, cluster, model)
                    codex_env, launch_args = _codex_launch(
                        client.base_url,
                        get_access_token(INFERENCE_SERVICE),
                        cluster,
                        model_info,
                        provider_prefix,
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
            model_info = _select_model(client, cluster, model)
            env.update(
                _aider_environment(
                    client.base_url,
                    get_access_token(INFERENCE_SERVICE),
                    cluster,
                    model_info,
                )
            )

    try:
        os.execvpe(agent, [agent, *launch_args, *ctx.args], env)
    except OSError as err:
        typer.echo(f"Could not execute {agent}: {err}", err=True)
        raise typer.Exit(1) from err


@cli.command()
def configure(
    ctx: typer.Context,
    agent: Annotated[Literal["opencode", "codex", "pi", "claude"], typer.Argument()],
    model: Annotated[
        str | None,
        typer.Option(
            "--default-model",
            "-m",
            help=(
                "Default model for the agent configuration (codex and claude; "
                "default: $ALCF_AI_MODEL or mistral-large-4)"
            ),
        ),
    ] = None,
    cluster: Annotated[
        str,
        typer.Option(
            "--default-cluster",
            "-c",
            help="Cluster serving the default model (codex and claude)",
        ),
    ] = DEFAULT_CLUSTER,
    provider_prefix: Annotated[
        str,
        typer.Option(
            "--provider-prefix",
            help="Prefix for generated provider IDs (include any trailing separator)",
        ),
    ] = PROVIDER_PREFIX,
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
    Generates a configuration template for the given agent.
    """
    if agent not in ("opencode", "codex", "pi"):
        if ctx.get_parameter_source("provider_prefix") != ParameterSource.DEFAULT:
            raise typer.BadParameter(
                "--provider-prefix is only supported for OpenCode, Codex, and pi",
                param_hint="--provider-prefix",
            )
    else:
        _validate_provider_prefix(provider_prefix)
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
    model = model or default_model_name()

    from .cli import _get_client

    client = _get_client()
    api_key = get_access_token(INFERENCE_SERVICE)

    model_infos: dict[str, list[dict[str, Any]]] = {
        cluster_name: models
        for cluster_name in client.list_endpoints()["clusters"]
        if (models := client.list_models(cluster_name))
    }

    approval = _AUTO_APPROVE_OVERWRITES.set(yes)
    try:
        match agent:
            case "opencode":
                edit_opencode(client.base_url, api_key, model_infos, provider_prefix)
            case "codex":
                edit_codex(
                    client.base_url,
                    api_key,
                    model_infos,
                    model,
                    cluster,
                    profile_name,
                    provider_prefix,
                )
            case "pi":
                edit_pi(client.base_url, api_key, model_infos, provider_prefix)
            case "claude":
                model_info = next(
                    (m for m in model_infos.get(cluster, []) if m.get("id") == model),
                    None,
                )
                edit_claude(
                    client.base_url, api_key, model, cluster, profile_name, model_info
                )
    except ConfigLoadError as err:
        logger.error(str(err))
        raise typer.Exit(1) from err
    finally:
        _AUTO_APPROVE_OVERWRITES.reset(approval)

    if _token_helper_command() is None:
        logger.warning(
            "Could not find a token helper (alcf-tokens or alcf-ai); embedded "
            "the current access token instead. Re-run this command when it "
            "expires."
        )
    else:
        logger.info(
            "Configured agents to refresh access tokens automatically; "
            "run `alcf-tokens login` if the refresh token expires."
        )
