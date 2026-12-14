import os
import re
import shlex
import ssl
from enum import Enum
from http import HTTPMethod
from ipaddress import IPv4Network, IPv6Network, ip_network
from pathlib import Path
from typing import (
    Annotated,
    Any,
    Callable,
    ClassVar,
    Literal,
    NewType,
    Self,
    TypedDict,
)

from dotenv import dotenv_values
from jinja2 import Environment, StrictUndefined, TemplateError, TemplateSyntaxError
from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    GetCoreSchemaHandler,
    ImportString,
    IPvAnyNetwork,
    PrivateAttr,
    SecretStr,
    field_validator,
    model_validator,
)
from pydantic_core import core_schema

from .auth import UserAuthEvent
from .base_scheduler import SchedulerAdapter

ResourceName = NewType("ResourceName", str)

# Allowed characters in resource names (and the replica names generated from
# them). Names are interpolated into URL paths and the pilot NGINX config, so
# this must stay free of whitespace and NGINX metacharacters ({ } ; " ' $ \ #).
# Names also become filesystem paths, so every "/"-separated segment must be
# non-empty and start with an alphanumeric: no "..", "." or absolute paths.
_NAME_SEGMENT = r"[a-zA-Z0-9][a-zA-Z0-9._\-]*"
RESOURCE_NAME_PATTERN = rf"^{_NAME_SEGMENT}(/{_NAME_SEGMENT})*$"

# A path proxied to a model backend (e.g. "chat/completions", "metrics")
_PROXY_PATH = re.compile(r"[a-zA-Z0-9._\-]+(/[a-zA-Z0-9._\-]+)*")
_AFFINITY_HEADER = re.compile(r"^X-[A-Za-z0-9][A-Za-z0-9-]{0,126}$")


def normalize_proxy_path(path: str) -> str:
    """
    Strip surrounding whitespace and slashes; reject anything that is not a
    plain, already-normalized relative path.
    """
    normalized = path.strip().strip("/")
    segments = normalized.split("/")
    if _PROXY_PATH.fullmatch(normalized) is None or any(
        set(segment) == {"."} for segment in segments
    ):
        raise ValueError(f"invalid proxied path {path!r}")
    return normalized


def upstream_endpoint_path(endpoint: str) -> str:
    """
    Backend path serving a Model's `supported_endpoints` entry. Shared by the
    gateway router (which calls it) and the pilot NGINX (which exposes it).
    """
    return f"/v1/{endpoint}"


class HealthCheckParams(BaseModel):
    """
    Inputs to first_common.health.perform_health_check.

    If url is an empty string, health check is disabled.
    """

    url: str
    api_key: "SecretRef | None" = None
    connect_timeout: float = 3.1
    read_timeout: float = 12
    http_method: HTTPMethod = HTTPMethod.GET
    json_body: Any | None = None
    status_range: tuple[int, int] = (200, 299)
    match_pattern: str | None = None
    attempts_per_check: int = 2
    attempt_delay: float = 0.1
    debounce: int = 3


class MTLSClientConfig(BaseModel):
    """
    A client certificate set for calling an externally-managed upstream that
    requires mutual TLS. Unrelated to the pilot CA and pilot client identities.

    The paths must exist at the same absolute paths inside both the
    `inference-gateway` and `controller-manager` containers (conventionally
    /run/secrets/upstream/<set>/{ca.crt,client.crt,client.key}).
    Rotating certificates requires restarting both services.
    """

    model_config = ConfigDict(frozen=True, extra="forbid")

    ca_file: str
    cert_file: str
    key_file: str

    @field_validator("ca_file", "cert_file", "key_file")
    @classmethod
    def must_be_absolute(cls, v: str) -> str:
        if not os.path.isabs(v):
            raise ValueError(f"{v!r} must be an absolute path inside the containers")
        return v

    def ssl_context(self) -> ssl.SSLContext:
        """Trust only `ca_file` and present the client cert; verify hostnames."""
        try:
            ctx = ssl.create_default_context(cafile=self.ca_file)
            ctx.load_cert_chain(self.cert_file, self.key_file)
        except OSError as exc:  # includes ssl.SSLError
            # Neither carries file contents, so the message is safe to persist
            raise MTLSLoadError(
                f"Could not load mTLS certificate set {self.cert_file!r}: {exc}"
            ) from exc
        return ctx


class MTLSLoadError(Exception):
    """An `MTLSClientConfig` file is missing, unreadable, or invalid."""


class UpstreamAffinityPolicy(BaseModel):
    """Opt-in request affinity for an externally managed StaticDeployment.

    Only the secret reference is declarative configuration. Its value is
    resolved by the data plane at request time; it is never placed in a
    catalog, Redis RouterConfig, diagnostic or upstream credential header.

    ``minerva-v1`` selects the exact legacy HMAC compatibility contract. It
    does not make the generic policy model- or cluster-specific.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    compatibility: Literal["minerva-v1"]
    header_name: str
    secret_ref: "SecretRef"
    cache_salt: bool = False

    @field_validator("header_name")
    @classmethod
    def safe_header_name(cls, value: str) -> str:
        if _AFFINITY_HEADER.fullmatch(value) is None:
            raise ValueError("upstream affinity header must be a bounded X-* name")
        if value.casefold() in {
            "x-alcf-session-id",
            "x-request-id",
            "x-first-deployment",
            "x-forwarded-for",
            "x-forwarded-proto",
        }:
            raise ValueError("upstream affinity header collides with a trusted field")
        return value

    @field_validator("secret_ref")
    @classmethod
    def environment_secret_only(cls, value: "SecretRef") -> "SecretRef":
        # The SecretRef allowlist prevents this from naming arbitrary gateway
        # environment such as database credentials.
        if not value.startswith("env_var://"):
            raise ValueError("upstream affinity requires an environment secret ref")
        return value


class HealthCheckResult(str, Enum):
    """
    Result from /health API check
    """

    healthy = "healthy"
    unhealthy = "unhealthy"
    unknown = "unknown"


class PilotDeploymentState(str, Enum):
    """
    Aggregated state of a PilotDeployment.

    Refer to aggregate_state() in pilot_replica_observer.py for the procedure to
    calculate this state from a PilotDeployment and its Replica children.
    """

    healthy = "healthy"
    degraded = "degraded"
    starting = "starting"
    stopping = "stopping"
    failed = "failed"
    # Launch-failure circuit breaker tripped; held at 0 until an operator resets
    halted = "halted"
    awaiting_capacity = "awaiting_capacity"
    offline = "offline"


class ReplicaState(str, Enum):
    """
    Lifecycle of a single PilotReplica model instance.
    """

    # initial states
    pending = "pending"  # desired; awaiting placement (no GPUs claimed)
    placed = "placed"  # GPUs claimed on a PilotJob; not yet launched
    launching = "launching"  # control plane Popen'd it; weights loading

    # poll until ready, timeout, or exited
    ready = "ready"  # serving; registered with the router
    unhealthy = "unhealthy"  # was READY, now failing /health

    # Terminal states:
    error = "error"  # Process exited with nonzero status code
    start_timeout = "start_timeout"  # Did not become healthy within max_startup_sec
    terminating = "terminating"  # being torn down
    terminated = "terminated"  # finished tear down


class UsageLimits(BaseModel):
    """
    Usage rate limits.

    Tokens and requests are metered using a GCRA (leaky bucket) algorithm to
    enable immediate bursts with smooth refill:
    - tpm: tokens/minute steady state usage
    - burst_tokens: Token bucket depth (max burst usage)
    - rpm: requests/minute steady state usage
    - burst_requests: Request bucket depth
    """

    tpm: int = 100_000
    burst_tokens: int = 200_000
    rpm: int = 120
    burst_requests: int = 10
    max_user_concurrency: int = 8

    @property
    def tokens_per_sec(self) -> float:
        return self.tpm / 60.0

    @property
    def requests_per_sec(self) -> float:
        return self.rpm / 60.0


class UsageOverride(BaseModel):
    """
    Override usage limits, targetting a user ID, username, or group ID.
    Only fields that are set to an integer are overridden.
    """

    kind: Literal["user_id", "username", "group_id"]
    id: str
    tpm: int | None = None
    burst_tokens: int | None = None
    rpm: int | None = None
    burst_requests: int | None = None
    max_user_concurrency: int | None = None


class UsagePolicy(BaseModel):
    """
    Usage rate limits, applied per-model x per-user.

    Allows overriding usage limits for specific users and groups.  Overrides are
    partial: only explicitly set fields are overwritten.

    Overrides are layered sequentially over the default: in case of conflicts,
    the last override wins.
    """

    default: UsageLimits = UsageLimits()
    overrides: list[UsageOverride] = []
    _cache: dict[tuple[str, str, frozenset[str]], UsageLimits] = PrivateAttr(
        default_factory=dict
    )

    def get_limits(self, user: UserAuthEvent) -> UsageLimits:
        """
        Get the usage limits for a specific user, including any overrides.
        """
        key = (user.id, user.username, frozenset(user.user_group_uuids))

        if key in self._cache:
            return self._cache[key]

        patch: dict[str, int] = {}
        group_ids = set(user.user_group_uuids)

        for override in self.overrides:
            if override.kind == "user_id" and override.id == user.id:
                patch.update(
                    override.model_dump(exclude_none=True, exclude={"kind", "id"})
                )
            elif override.kind == "username" and override.id == user.username:
                patch.update(
                    override.model_dump(exclude_none=True, exclude={"kind", "id"})
                )
            elif override.kind == "group_id" and override.id in group_ids:
                patch.update(
                    override.model_dump(exclude_none=True, exclude={"kind", "id"})
                )

        result = self.default.model_copy(update=patch)
        self._cache[key] = result
        return result


class OverloadPolicy(BaseModel):
    """
    Retry-After parameters for overloaded models.
    """

    short_retry_sec: int = 15  # micro-contention Retry-After base
    retry_jitter_percent: int = 30  # server-side jitter to break retry herds


class RouterParams(BaseModel):
    """
    Desired deployment routing configuration.
    """

    weight: int = 1
    max_backend_concurrency: int = 16
    cooldown_threshold: int = 3
    cooldown_window_sec: int = 30
    cooldown_bench_sec: int = 60


class SSHDiscovery(BaseModel):
    """Discover each host's GPUs through concurrent SSH commands."""

    method: Literal["ssh"] = "ssh"
    timeout_sec: float = Field(5.0, gt=0)


class PalsDiscovery(BaseModel):
    """Discover GPUs with one labeled PALS rank per scheduler host."""

    method: Literal["pals"] = "pals"
    launcher_path: Path
    timeout_sec: float = Field(35.0, gt=0)


GpuDiscovery = Annotated[
    SSHDiscovery | PalsDiscovery,
    Field(discriminator="method"),
]


class NodeMonitorConfig(BaseModel):
    """Optional site-published node exporter and its job-private endpoint."""

    model_config = ConfigDict(extra="forbid")

    executable: Path
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    port: int = Field(ge=1024, le=65535)
    interface: str = Field(pattern=r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,14}$")

    @field_validator("executable")
    @classmethod
    def absolute_executable(cls, value: Path) -> Path:
        if not value.is_absolute() or ".." in value.parts:
            raise ValueError(
                "node monitor executable must be an absolute path without traversal"
            )
        return value


# Scheduler job name of a quarantine job: this prefix, the environment and the
# host.
QUARANTINE_JOB_PREFIX = "first_quar_"
QUARANTINE_VAR_PREFIX = "FIRST_QUAR_"


class NodeAdmission(BaseModel):
    """
    Node screening the pilot performs at startup, before serving anything.

    `checks` names entries in `first_pilot.node_checks`. If any node fails a
    check, the pilot applies `on_failure` and exits, so the gateway's ordinary
    retry submits a replacement job.

    - `exit`: do nothing more; the scheduler may hand the node out again.
    - `pbs_quarantine`: submit an exclusive sleep job on each failing node, and
      delete this environment's queued quarantine jobs on nodes that passed.
    """

    checks: list[str] = []
    on_failure: Literal["exit", "pbs_quarantine"] = "exit"
    environment: Literal["dev", "prod"] | None = None

    # A GPU needs ceil(total MiB * fraction) + reserve MiB free to pass.
    minimum_free_memory_fraction: float = Field(0.95, gt=0, le=1)
    memory_reserve_mib: int = Field(256, ge=0)

    # A site-approved, unused rendezvous port; no scanning or automatic fallback.
    tcp_probe_port: int | None = Field(None, ge=1024, le=65535)

    quarantine_walltime_min: int = Field(7 * 24 * 60, ge=1)
    max_quarantined_nodes: int = Field(8, ge=1)

    @model_validator(mode="after")
    def quarantine_requires_environment(self) -> Self:
        if self.on_failure == "pbs_quarantine" and self.environment is None:
            raise ValueError("on_failure: pbs_quarantine requires environment")
        if "tcp_self_connect" in self.checks and self.tcp_probe_port is None:
            raise ValueError("tcp_self_connect requires tcp_probe_port")
        return self


# Broadest network an `ip_allowlist` entry may name, per IP version.
IP_ALLOWLIST_MIN_PREFIXLEN = {4: 24, 6: 64}


def _parse_allowlist_entry(value: Any) -> Any:
    """
    Parse an allow-list entry strictly: a network with host bits set (e.g.
    10.0.0.1/24) is a typo for either a host or a network, so it is rejected
    rather than silently widened. A bare address is a single host (/32, /128).
    """
    if isinstance(value, (IPv4Network, IPv6Network)):
        return value
    if not isinstance(value, str):
        raise ValueError(f"must be a string IP network, not {type(value).__name__}")
    try:
        return ip_network(value, strict=True)
    except ValueError as exc:
        raise ValueError(f"not a valid IP network: {exc}") from exc


def _check_allowlist_breadth(
    net: IPv4Network | IPv6Network,
) -> IPv4Network | IPv6Network:
    """Reject wildcard and overly broad networks."""
    if net.prefixlen == 0:
        raise ValueError(f"{net} matches every address; list the gateway hosts")
    version, prefixlen = net.version, net.prefixlen
    # An IPv4-mapped IPv6 network (::ffff:a.b.c.d/n) admits IPv4 clients.
    if isinstance(net, IPv6Network) and net.network_address.ipv4_mapped is not None:
        version, prefixlen = 4, prefixlen - 96
    minimum = IP_ALLOWLIST_MIN_PREFIXLEN[version]
    if prefixlen < minimum:
        raise ValueError(
            f"{net} is too broad: IPv{version} entries must be /{minimum} or narrower"
        )
    return net


IpAllowlist = Annotated[
    list[
        Annotated[
            IPvAnyNetwork,
            BeforeValidator(_parse_allowlist_entry),
            AfterValidator(_check_allowlist_breadth),
        ]
    ],
    Field(min_length=1),
]
"""
Source networks the pilot NGINX admits (besides loopback). Serializes as
strings such as "140.221.33.155/32".
"""


class PilotConfig(BaseModel):
    """
    HPC Cluster-wide configuration for the pilot system.

    Controls how pilots are started and configured.
    """

    scheduler_adapter: ImportString[type[SchedulerAdapter]]
    scheduler_config: dict[str, Any] = {}

    job_walltime_min: int
    pilot_max_idle_time_min: int = 60
    pilot_max_unhealthy_time_min: int = 5
    max_concurrent_jobs: int = 100
    # Consecutive pilots ending before their manager comes up that halt new
    # submissions on the cluster until an admin reset (see Cluster).
    max_consecutive_pilot_start_failures: int = 3
    # Total nodes across all of the cluster's active pilot jobs.
    max_num_nodes: int
    # A PilotDeployment whose num_nodes exceeds this is rejected at plan/apply,
    # and the controller refuses to place or submit it.
    max_nodes_per_job: int = Field(ge=1)
    gpus_per_node: int
    queue: str
    account: str
    scheduler_flags: str = ""
    workdir: Path
    external_port: int
    nginx_path: Path
    ip_allowlist: IpAllowlist
    node_file_env: str
    gpu_discovery: GpuDiscovery = Field(default_factory=SSHDiscovery)
    node_admission: NodeAdmission = Field(default_factory=NodeAdmission)
    node_monitor: NodeMonitorConfig | None = Field(
        None, exclude_if=lambda value: value is None
    )
    submit_script_preamble: str
    pilot_path: Path
    job_name_prefix: str = Field("__FIRST_PILOT_", pattern=r"[a-zA-Z0-9_]+")

    # Path to the pre-staged PilotRuntimeConfig YAML on the target filesystem,
    # holding the CA and pilot server cert. The submitter specializes it per
    # job with PILOT_* environment overrides.
    pilot_config_path: Path

    @model_validator(mode="after")
    def quarantine_jobs_are_not_pilot_jobs(self) -> Self:
        # The orphan reaper terminates unknown jobs carrying job_name_prefix.
        if QUARANTINE_JOB_PREFIX.startswith(
            self.job_name_prefix
        ) or self.job_name_prefix.startswith(QUARANTINE_JOB_PREFIX):
            raise ValueError(
                f"job_name_prefix {self.job_name_prefix!r} would claim quarantine "
                f"jobs ({QUARANTINE_JOB_PREFIX}*) as pilot jobs"
            )
        return self


class DemandSignalConfig(BaseModel):
    """Model-level config for the shared demand signal all of a model's
    pilot deployments scale from.

    The demand signal combines in-flight request count with an estimate of
    rejected-but-would-be-inflight demand to produce a single demand metric.

    - `reject_window_sec`: rejection rate is obtained from the rise in total
    model rejections over this window
    - `avg_request_duration_sec`: rejections/sec is multiplied by this duration
    to obtain the expected number of requests that would be running if the
    rejected traffic had been admitted.
    - `ewma_alpha`: the autoscaler samples demand on a fixed ~10s clock and
    smooths it into an exponentially weighted moving average
    (`ewma = alpha*sample + (1-alpha)*ewma`).
    """

    reject_window_sec: int = 60
    avg_request_duration_sec: int = 30
    ewma_alpha: float = Field(0.5, ge=0.01, le=1.0)

    def calculate_demand(self, inflight: float, reject_rate: float) -> float:
        return inflight + reject_rate * self.avg_request_duration_sec


class DemandThresholdStrategy(BaseModel):
    """
    A per-deployment policy for automatically scaling a PilotDeployment from the
    shared per-model demand signal, setting the desired number of replicas by a
    ladder of thresholds.

    The demand signal itself (EWMA, reject window) is configured on the parent
    Model via `DemandSignalConfig`; this strategy only expresses how a single
    deployment reacts to that signal.
    """

    strategy: Literal["DemandThresholdStrategy"] = "DemandThresholdStrategy"

    # Act immediately on first nonzero sample:
    immediate_cold_start: bool = True

    # --- Scale-down policy ---
    # EWMA demand must be at or below the threshold for this duration before
    # scaling down.
    scale_down_sustain_sec: int = 2 * 60 * 60

    # Ordered (demand_lower_bound_exclusive, num_replicas)
    scaling_thresholds: list[tuple[float, int]] = [
        (0.0, 1),
        (10.0, 2),
    ]

    @field_validator("scaling_thresholds")
    @classmethod
    def _check_thresholds(cls, v: list[tuple[float, int]]) -> list[tuple[float, int]]:
        demands = [rung[0] for rung in v]
        targets = [rung[1] for rung in v]
        if demands != sorted(demands):
            raise ValueError("scaling_thresholds demands must be in sorted order")
        if targets != sorted(targets):
            raise ValueError("scaling_thresholds targets must be in sorted order")
        if len(demands) != len(set(demands)):
            raise ValueError("scaling_thresholds demands must be unique")
        if len(targets) != len(set(targets)):
            raise ValueError("scaling_thresholds targets must be unique")
        return v


class RuntimeScriptContext(TypedDict):
    """Values assigned by the pilot at replica launch time."""

    replica_name: str
    """Unique name of this replica (generated by pilot system)"""

    served_model_name: str
    """`served_model_name` from the launch spec."""

    uds: str
    """Absolute path to the Unix domain socket the replica must listen on."""

    gpus_per_node: int
    num_nodes: int

    gpus_by_host: dict[str, list[str]]
    """
    GPU ids allocated to this replica, grouped by hostname. Order within each
    list is preserved from the scheduler's claim.
    """

    env: dict[str, str]
    """
    Merged template + deployment `env`. Also injected into the subprocess
    environment, so most templates do not need to reference it directly.
    """

    max_model_len: int | None
    """`max_model_len` of the parent Model; None when the Model omits it."""


class ScriptTemplateContext(TypedDict):
    """
    Variables made available to the `LaunchTemplate` serve and stop script
    templates when they are rendered.
    """

    runtime: RuntimeScriptContext
    parameters: dict[str, str | int | float | None]
    """Launch parameters resolved against the `LaunchTemplate` definitions."""
    quote: Callable[[str], str]
    """`shlex.quote`, also available as the `| quote` filter."""


def render_script(template: str, context: ScriptTemplateContext) -> str:
    """
    Render a script template with a strict context. The same function validates
    templates at apply time and renders them on the pilot, so anything that
    passes validation renders identically at launch.
    """
    env = Environment(undefined=StrictUndefined)
    env.filters["quote"] = shlex.quote
    try:
        return env.from_string(template).render(**context)
    except (TemplateSyntaxError, TemplateError, TypeError) as exc:
        raise ValueError(f"script template failed to render: {exc}") from exc


class ResolvedLaunchSpec(BaseModel):
    """
    A `LaunchSpec` merged with its `LaunchTemplate` by the gateway. This is what
    the pilot receives; it has already been validated and carries no validators.
    """

    served_model_name: str
    gpus_per_node: int
    num_nodes: int
    max_model_len: int | None
    env: dict[str, str]
    parameters: dict[str, str | int | float | None]

    serve_script_template: str
    pre_stop_script_template: str | None
    post_stop_script_template: str | None

    max_startup_sec: int
    max_unhealthy_sec: int | None
    pre_stop_timeout_sec: float
    post_stop_timeout_sec: float
    health_check: HealthCheckParams


class GpuClaim(BaseModel):
    """
    An reservation of GPUs on a host.

    Tracked by the Pilot system when placing replicas onto pilot jobs.  Included
    in each ReplicaStartRequest to start the replica on the desired GPUs.
    """

    hostname: str
    gpu_ids: list[str]


class SecretRef(str):
    """
    A pydantic field that allows secrets to be included as references to a
    remote resource in the declarative configuration.

    For example: the value SecretRef("env_var://FIRST_UPSTREAM_KEY_METIS") is used so
    that the declarative configuration can be applied on a machine without access to
    the secret values. The gateway will resolve() the secret value just-in-time.

    `env_var://` may only name variables matching `ENV_VAR_PATTERN`, so a manifest
    cannot send other gateway secrets (e.g. the database URL) to an upstream.

    Extend `_resolvers` to add support for additional Secret Vaulting strategies.
    """

    ENV_VAR_PATTERN: ClassVar[re.Pattern[str]] = re.compile(
        r"FIRST_UPSTREAM_KEY_[A-Z0-9_]+"
    )

    @classmethod
    def _check_env_var_name(cls, name: str) -> None:
        if cls.ENV_VAR_PATTERN.fullmatch(name) is None:
            raise ValueError(
                f"env_var:// secret refs must name a variable matching "
                f"^{cls.ENV_VAR_PATTERN.pattern}$; got {name!r}"
            )

    @staticmethod
    def _from_env_var(name: str) -> str:
        SecretRef._check_env_var_name(name)
        envs = {
            **(dotenv_values(".env")),
            **(dotenv_values(".env.secret")),
            **os.environ,
        }
        if (val := envs.get(name)) is not None:
            return val
        raise ValueError(f"environment variable {name!r} is not set")

    @classmethod
    def __get_pydantic_core_schema__(
        cls, source_type: Any, handler: GetCoreSchemaHandler
    ) -> core_schema.CoreSchema:
        return core_schema.no_info_after_validator_function(
            cls._validate, core_schema.str_schema()
        )

    @classmethod
    def _validate(cls, value: str) -> "SecretRef":
        if not any(value.startswith(pfx) for pfx in cls._prefixes):
            raise ValueError(f"Secret Ref must be prefixed by one of: {cls._prefixes}")
        scheme, _, payload = value.partition("://")
        if scheme == "env_var":
            cls._check_env_var_name(payload)
        return cls(value)

    def resolve(self) -> SecretStr:
        scheme, sep, payload = self.partition("://")
        if sep and scheme in self._resolvers:
            return SecretStr(self._resolvers[scheme](payload))
        raise AssertionError(f"No secret resolver registered for {self}")

    _resolvers: ClassVar[dict[str, Callable[[str], str]]] = {
        "env_var": _from_env_var,
    }

    _prefixes = sorted(f"{k}://" for k in _resolvers)
