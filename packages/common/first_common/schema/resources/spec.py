import json
import shlex
from typing import Annotated, Any, ClassVar, Literal, Self
from urllib.parse import urlsplit

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    StrictFloat,
    StrictInt,
    StrictStr,
    field_validator,
    model_validator,
)

from ..types import (
    DemandSignalConfig,
    DemandThresholdStrategy,
    HealthCheckParams,
    MTLSClientConfig,
    OverloadPolicy,
    PilotConfig,
    ResolvedLaunchSpec,
    ResourceName,
    RouterParams,
    RuntimeScriptContext,
    ScriptTemplateContext,
    SecretRef,
    UpstreamAffinityPolicy,
    UsagePolicy,
    normalize_proxy_path,
    render_script,
)

# `json` parameters hold a structure; `coerce` turns it into one JSON string.
ParameterValue = (
    StrictStr | StrictInt | StrictFloat | dict[str, JsonValue] | list[JsonValue] | None
)
PreStopTimeout = Annotated[float, Field(gt=0, le=150.0)]
PostStopTimeout = Annotated[float, Field(gt=0, le=50.0)]


class ResourceSpec(BaseModel):
    """
    Base class for registering specs that can be referenced in a
    `ResourceManifest`.
    """

    model_config = ConfigDict(from_attributes=True)
    registry: ClassVar[dict[str, type["ResourceSpec"]]] = {}

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        # Only direct subclasses are registered:
        if cls.__bases__[0] is ResourceSpec:
            if cls.__name__.endswith("Spec"):
                kind = cls.__name__[:-4]
                ResourceSpec.registry[kind] = cls
            else:
                raise RuntimeError(
                    "Direct subclass of ResourceSpec: name must end in 'Spec'"
                )


class AccessGroupSpec(ResourceSpec):
    """
    Specifies model access permissions by user group/domain membership.
    """

    allowed_groups: list[str]
    allowed_domains: list[str]


class RetirementReplacement(BaseModel):
    """Explicit client-side migration guidance, never a routing instruction."""

    model_config = ConfigDict(extra="forbid")

    cluster_name: ResourceName
    model_name: ResourceName
    base_url: str

    @field_validator("base_url")
    @classmethod
    def safe_base_url(cls, value: str) -> str:
        parsed = urlsplit(value)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
            or any(c.isspace() for c in value)
        ):
            raise ValueError(
                "replacement base_url must be an HTTPS URL without credentials, query or fragment"
            )
        return value.rstrip("/")


class RetiredDeployment(BaseModel):
    """
    Tombstone for a deployment that was removed from a still-listed Model.
    Requests pinned to it (by deployment name, or by cluster on the V1 compat
    routes) get a 410 naming the model's remaining deployments, not a 404.
    """

    model_config = ConfigDict(extra="forbid")

    name: ResourceName
    cluster_name: ResourceName
    replacement: RetirementReplacement | None = None


class ModelSpec(ResourceSpec):
    """
    The top-level Model resource, which may be backed by multiple child
    deployments.

    The model resource specifies access permissions and what gateway API
    endpoints the model supports.

    max_model_len specifies the maximum context window for LLM models.  It is shared
    across all deployments of the model.  The same model at different context lengths
    is represented by multiple entries (e.g. claude-opus-4-8 vs. claude-opus-4-8-1m).

    A `retired` model is a tombstone: it has no deployments, is hidden from
    model listings, and requests for it get a 410 instead of a 404.
    `retired_deployments` records deployments removed from a model that is
    still served elsewhere.

    `sticky_session_duration_min` > 0 enables best-effort session affinity for
    backends with prefix caching (e.g. vLLM): requests sharing a (user, model or
    pinned deployment, X-ALCF-Session-ID) prefer the backend that served the
    session last.  Each admitted request renews the session for this many
    minutes.  A sticky backend that is benched, gone, or full is skipped and the
    session re-pins to wherever the request lands.  0 (default) disables it.
    """

    access_group_name: ResourceName
    supported_endpoints: list[str]
    aliases: list[str] = []
    usage_limits: UsagePolicy = UsagePolicy()
    overload: OverloadPolicy = OverloadPolicy()
    demand_signal: DemandSignalConfig = DemandSignalConfig()
    max_model_len: int | None = Field(None, ge=1)
    display_name: str | None = None
    capabilities: dict[str, Any] = {}
    retired: bool = False
    retired_deployments: list[RetiredDeployment] = []
    sticky_session_duration_min: int = Field(0, ge=0, le=24 * 60)

    @field_validator("supported_endpoints")
    @classmethod
    def normalize_endpoints(cls, v: list[str]) -> list[str]:
        return [normalize_proxy_path(e) for e in v]

    @field_validator("retired_deployments")
    @classmethod
    def unique_retired_deployments(
        cls, v: list[RetiredDeployment]
    ) -> list[RetiredDeployment]:
        names = [d.name for d in v]
        if len(names) != len(set(names)):
            raise ValueError("retired_deployments names must be unique")
        return v


class ClusterSpec(ResourceSpec):
    """
    An HPC cluster to which deployments are tied.

    If pilot_system is not None, this cluster is understood to support Pilot Job
    submissions.  Otherwise, it assumed that the cluster is used for
    StaticDeployments where model launching is handled externally.
    """

    health_check: HealthCheckParams
    maintenance_notice: str | None = None
    pilot_system: PilotConfig | None = None


class StaticDeploymentSpec(ResourceSpec):
    """
    Static Deployments of a Model should be used when the model lifecycle is
    externally-managed and FIRST merely proxies to a given URL.

    The deployment is "static" in the sense that we do nothing to start or scale
    the model.

    Set `mtls` when the upstream requires a client certificate: it secures
    requests to `api_url` and the `health_check` URL.  Metrics are scraped by
    Prometheus, which needs a scrape job per certificate set (see
    deploy/prometheus.yml).
    """

    cluster_name: ResourceName
    model_name: ResourceName

    api_url: str
    api_key: SecretRef | None = None
    mtls: MTLSClientConfig | None = None
    upstream_affinity: UpstreamAffinityPolicy | None = None
    upstream_model_name: str

    router_params: RouterParams = RouterParams()

    health_check: HealthCheckParams

    prometheus_metrics_path: str | None = "/metrics"
    prometheus_scrape_interval_sec: int = 15

    @model_validator(mode="after")
    def keys_only_over_https(self) -> Self:
        """An API key must never be sent to an upstream in cleartext. (An empty
        health_check url disables the check, so nothing is sent.)"""
        for field, url, key in (
            ("api_url", self.api_url, self.api_key),
            ("health_check.url", self.health_check.url, self.health_check.api_key),
        ):
            if key is not None and url and urlsplit(url).scheme.lower() != "https":
                raise ValueError(f"{field} must use https when an api_key is set")
        return self


class ScriptParameter(BaseModel):
    """A typed input that a `LaunchTemplate` requires from each deployment."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["str", "int", "float", "json"]
    required: bool = False
    default: ParameterValue = None
    minimum: float | None = None
    maximum: float | None = None

    def coerce(self, name: str, value: ParameterValue) -> str | int | float | None:
        """Validate a supplied value; null (or absent) inherits the default.

        A `json` value is a YAML object/array, encoded here as one JSON string.
        """
        if value is None:
            value = self.default
        if value is None:
            if self.required:
                raise ValueError(f"parameter {name!r} is required")
            return None
        if self.type == "str":
            if not isinstance(value, str):
                raise ValueError(f"parameter {name!r} must be str")
            return value
        if self.type == "json":
            if not isinstance(value, (dict, list)):
                raise ValueError(f"parameter {name!r} must be a JSON object or array")
            try:
                return json.dumps(
                    value, sort_keys=True, separators=(",", ":"), allow_nan=False
                )
            except ValueError:  # NaN and Infinity are not JSON
                raise ValueError(f"parameter {name!r} must be valid JSON") from None
        if not isinstance(value, (int, float)) or (
            self.type == "int" and not isinstance(value, int)
        ):
            raise ValueError(f"parameter {name!r} must be {self.type}")
        if self.minimum is not None and value < self.minimum:
            raise ValueError(f"parameter {name!r} must be >= {self.minimum}")
        if self.maximum is not None and value > self.maximum:
            raise ValueError(f"parameter {name!r} must be <= {self.maximum}")
        return value

    @model_validator(mode="after")
    def check_default(self) -> Self:
        if self.default is not None:
            self.coerce("default", self.default)
        return self


class LaunchSpec(BaseModel):
    """
    Per-deployment inputs to a `LaunchTemplate`. Null overrides inherit the
    template's value.
    """

    model_config = ConfigDict(extra="forbid")

    served_model_name: str
    gpus_per_node: int = Field(gt=0)
    num_nodes: int = Field(gt=0)
    parameters: dict[str, ParameterValue] = {}
    env: dict[str, str] = {}

    max_startup_sec: int | None = Field(default=None, gt=0)
    max_unhealthy_sec: int | None = Field(default=None, gt=0)
    pre_stop_timeout_sec: PreStopTimeout | None = None
    post_stop_timeout_sec: PostStopTimeout | None = None
    health_check: HealthCheckParams | None = None


_SAMPLE_VALUES: dict[str, ParameterValue] = {
    "str": "x",
    "int": 1,
    "float": 1.0,
    "json": {},
}
_SAMPLE_RUNTIME = RuntimeScriptContext(
    replica_name="replica",
    served_model_name="model",
    uds="/tmp/replica.sock",
    gpus_per_node=1,
    num_nodes=1,
    gpus_by_host={"host": ["0"]},
    env={},
    max_model_len=4096,
)


class LaunchTemplateSpec(ResourceSpec):
    """
    Reusable serve and stop scripts for a family of PilotDeployments, with the
    typed `parameters` each deployment must supply and lifecycle defaults a
    deployment may override.

    Templates are Jinja2 and may reference `runtime.*`, `parameters.*`, and the
    `quote` filter (see `ScriptTemplateContext`).
    """

    parameters: dict[str, ScriptParameter] = {}
    env: dict[str, str] = {}

    serve_script_template: str
    pre_stop_script_template: str | None = None
    post_stop_script_template: str | None = None

    max_startup_sec: int = Field(gt=0)
    max_unhealthy_sec: int | None = Field(default=None, gt=0)
    pre_stop_timeout_sec: PreStopTimeout = 20.0
    post_stop_timeout_sec: PostStopTimeout = 50.0
    health_check: HealthCheckParams

    @model_validator(mode="after")
    def check_templates(self) -> Self:
        reserved = [name for name in self.parameters if hasattr(dict, name)]
        if reserved:
            raise ValueError(f"reserved parameter names: {reserved}")
        # Render once against a fully populated context so typos, bad filters
        # and syntax errors fail at apply time rather than on the pilot.
        # Bounds apply to real defaults/values, not synthetic rendering samples.
        context = ScriptTemplateContext(
            runtime=_SAMPLE_RUNTIME,
            parameters={
                name: (
                    p.coerce(name, p.default)
                    if p.default is not None
                    else ScriptParameter(type=p.type).coerce(
                        name, _SAMPLE_VALUES[p.type]
                    )
                )
                for name, p in self.parameters.items()
            },
            quote=shlex.quote,
        )
        for field in (
            "serve_script_template",
            "pre_stop_script_template",
            "post_stop_script_template",
        ):
            template = getattr(self, field)
            if template is not None:
                try:
                    render_script(template, context)
                except ValueError as exc:
                    raise ValueError(f"{field}: {exc}") from exc
        return self

    def resolve(
        self, launch: LaunchSpec, max_model_len: int | None
    ) -> ResolvedLaunchSpec:
        unknown = launch.parameters.keys() - self.parameters.keys()
        if unknown:
            raise ValueError(f"unknown parameters: {sorted(unknown)}")
        values = self.model_dump(exclude={"parameters", "env"})
        values.update(
            launch.model_dump(exclude_none=True, exclude={"parameters", "env"})
        )
        return ResolvedLaunchSpec(
            **values,
            max_model_len=max_model_len,
            env=self.env | launch.env,
            parameters={
                name: p.coerce(name, launch.parameters.get(name))
                for name, p in self.parameters.items()
            },
        )


class PilotDeploymentSpec(ResourceSpec):
    """
    Pilot Deployments of a Model should be used when the model is launched
    inside of an HPC job allocation. The `first-pilot` package and command line
    entrypoint provides an mTLS-secured control plane and replica process
    manager to spawn model replicas dynamically.

    Pilot deployments are auto-scaled when `scaling_strategy` is set.
    Otherwise, use the `set_desired_pilot_replicas` API to manually scale the
    deployment.
    """

    cluster_name: ResourceName
    model_name: ResourceName

    router_params: RouterParams = RouterParams()

    # Pilot NGINX admits the metrics identity only on GET /replicas/.../metrics,
    # so the path must end in /metrics (validated below).
    prometheus_metrics_path: str | None = "/metrics"
    prometheus_scrape_interval_sec: int = 15

    scaling_strategy: DemandThresholdStrategy | None = None
    min_replicas: int = 0
    max_replicas: int = 1

    launch_template_name: ResourceName
    launch_spec: LaunchSpec
    max_consecutive_launch_failures: int = 3

    @field_validator("prometheus_metrics_path")
    @classmethod
    def metrics_path_ends_in_metrics(cls, v: str | None) -> str | None:
        if v and not f"/{normalize_proxy_path(v)}".endswith("/metrics"):
            raise ValueError(
                f"prometheus_metrics_path {v!r} must end in '/metrics': pilot "
                "NGINX admits the metrics identity on no other path"
            )
        return v
