import hashlib
import math
import random
from datetime import datetime, timezone
from typing import NoReturn

from first_common.errors import (
    DeploymentRetired,
    FirstError,
    ModelRetired,
    NotFound,
    RequestTooLarge,
    ServiceUnavailable,
    StartupBlocked,
    TooManyRequests,
)
from first_common.schema.resources.spec import RetiredDeployment
from first_common.schema.types import OverloadPolicy, UsageLimits
from first_gateway.apiserver.auth import user_can_access_group
from first_gateway.apiserver.dependencies import AuthUser

from ..api_paths import API_PREFIX
from ..database.redis.admission import (
    AdmissionController,
    AdmitResult,
    AdmitStatus,
    CandidateBackend,
    CapacityReason,
    QuotaReason,
)
from ..database.redis.keys import Keys
from ..database.redis.router_config import DeploymentConfig, ModelConfig, RouterConfig

# Session IDs longer than this are hashed before they go into a Redis key.
MAX_SESSION_ID_LEN = 128


def sticky_session_key(
    model: ModelConfig,
    user_id: str,
    deployment_name: str | None,
    session_id: str | None,
) -> str | None:
    """
    Redis key pinning this (user, model or deployment, session) to a backend,
    or None if the model does not use sticky sessions.

    A missing session ID is one implicit session per user and model (or
    deployment).
    """
    if model.sticky_session_duration_min <= 0:
        return None
    sid = session_id or ""
    if len(sid) > MAX_SESSION_ID_LEN:
        sid = hashlib.sha256(sid.encode()).hexdigest()
    return Keys.sticky_session(model.name, deployment_name, user_id, sid)


def get_shuffled_backends(
    model: ModelConfig,
    deployment_name: str | None = None,
    *,
    retirement_alternatives: list[dict[str, str]] | None = None,
) -> list[CandidateBackend]:
    """
    Generate list of backend candidates for a given model and deployment (if provided).

    The shuffle order is obtained by weighted random selection (without
    replacement) of backends according to the deployment weight.
    """

    if deployment_name:
        d = next((d for d in model.deployments if d.name == deployment_name), None)
        if d is None:
            if retired := model.retired_deployment(deployment_name):
                raise deployment_retired_error(
                    model,
                    retired,
                    subject=f"Deployment '{retired.name}'",
                    requested_base_path=deployment_base_path(retired.name),
                    alternatives=retirement_alternatives
                    if retirement_alternatives is not None
                    else (
                        []
                        if retired.replacement
                        else [
                            {
                                "deployment": live.name,
                                "cluster": live.cluster_name,
                                "base_path": deployment_base_path(live.name),
                            }
                            for live in model.deployments
                        ]
                    ),
                )
            raise NotFound(
                f"{deployment_name=} was not found in the current configuration."
            )
        deployments = [d]
    else:
        deployments = model.deployments

    if not deployments:
        return []

    # Sorting by an Exp(weight) draw is equivalent to repeatedly picking from
    # the remaining backends with probability proportional to weight.
    items = sorted(
        (
            (random.expovariate(d.router_params.weight), backend, d.router_params)
            for d in deployments
            if d.router_params.weight > 0
            for backend in d.backends
        ),
        key=lambda item: item[0],
    )

    return [
        CandidateBackend(
            uid=backend.id,
            max_backend_concurrency=router_params.max_backend_concurrency,
            cooldown_threshold=router_params.cooldown_threshold,
        )
        for _, backend, router_params in items
    ]


async def admit_request(
    user: AuthUser,
    model: ModelConfig,
    admission_controller: AdmissionController,
    backend_candidates: list[CandidateBackend],
    request_id: str,
    estimated_tokens: int = 0,
    deployment_name: str | None = None,
    charge_request: bool = True,
    session_id: str | None = None,
) -> AdmitResult:
    """
    Admit the request and return the result naming the backend that will
    serve it.  This uses probabilities through the admission controler, which
    takes in to account weights and recent activities.

    Pass `charge_request=False` when retrying a request that was already
    admitted, so it only counts once against the user's RPM.

    `session_id` (from the first of SESSION_HEADERS sent) keys the sticky session on
    models that enable them.
    """

    usage_limits = model.usage_limits.get_limits(user)

    # A request costing more than the bucket depth can never be admitted, no
    # matter how long the client waits: fail fast instead of handing out a
    # Retry-After that would only be rejected again.
    if usage_limits.tpm > 0 and estimated_tokens > usage_limits.burst_tokens:
        raise RequestTooLarge(
            f"Request is estimated at {estimated_tokens:,} tokens, which exceeds "
            f"the per-request limit of {usage_limits.burst_tokens:,} tokens for "
            f"model {model.name}. Reduce the prompt size or the maximum output "
            "tokens and try again.",
            info={
                "reject_reason": "request_too_large",
                "estimated_tokens": estimated_tokens,
                "burst_tokens": usage_limits.burst_tokens,
            },
        )

    admit_result = await admission_controller.admit(
        request_id=request_id,
        model_name=model.name,
        user_id=user.id,
        candidates=backend_candidates,
        estimated_tokens=estimated_tokens,
        quota=usage_limits,
        charge_request=charge_request,
        sticky_key=sticky_session_key(model, user.id, deployment_name, session_id),
        sticky_ttl_sec=model.sticky_session_duration_min * 60,
    )
    if not admit_result.admitted:
        raise_admit_error(admit_result, usage_limits, model, deployment_name)

    if admit_result.backend_id:
        return admit_result
    else:
        raise NotFound(f"Backend not found for model {model.name}.")


def get_deployment_from_backend_id(
    deployments: list[DeploymentConfig],
    backend_id: str,
) -> DeploymentConfig:
    """Return the deployment that includes a specific backend ID."""

    return next(
        d
        for d in deployments
        if any(backend.id == backend_id for backend in d.backends)
    )


def jittered_retry_after(
    retry_after_sec: float | None, overload: OverloadPolicy
) -> int | None:
    """
    Whole-second Retry-After for an admission rejection.
    Jitter only ever lengthens the wait.
    """
    base = retry_after_sec or overload.short_retry_sec
    if not base or base <= 0:
        return None
    jitter = max(0, overload.retry_jitter_percent) / 100
    return max(1, math.ceil(base * (1 + random.uniform(0, jitter))))


def raise_admit_error(
    admit_result: AdmitResult,
    usage_limits: UsageLimits,
    model: ModelConfig,
    deployment_name: str | None = None,
) -> NoReturn:
    """
    Raise the client-facing error for a rejected admission.

    Every error carries a short `<status>:<reason>` code in
    `info["reject_reason"]`, e.g. `quota:user_tpm`.
    """
    retry_after_sec = jittered_retry_after(admit_result.retry_after_sec, model.overload)
    retry_str = f" Retry in {retry_after_sec} seconds." if retry_after_sec else ""

    if admit_result.status == AdmitStatus.REJECT_QUOTA:
        quota_reason = admit_result.quota_reason
        info = {
            "reject_reason": f"quota:{quota_reason.value if quota_reason else 'unknown'}"
        }
        if quota_reason == QuotaReason.USER_CONCURRENCY:
            message = f"Concurrent requests above {usage_limits.max_user_concurrency}."
        elif quota_reason == QuotaReason.USER_RPM:
            message = f"Requests per minute above {usage_limits.rpm}."
        elif quota_reason == QuotaReason.USER_TPM:
            message = f"Tokens per minute above {usage_limits.tpm}."
        else:
            raise FirstError(
                f"Uncaught reject reason for status {admit_result.status}: {quota_reason}.",
                info=info,
            )
        raise TooManyRequests(
            message + retry_str, retry_after_sec=retry_after_sec, info=info
        )

    if admit_result.status == AdmitStatus.REJECT_CAPACITY:
        capacity_reason = admit_result.capacity_reason
        info = {
            "reject_reason": f"capacity:{capacity_reason.value if capacity_reason else 'unknown'}"
        }
        if capacity_reason == CapacityReason.SATURATED:
            message = "Backend saturated."
        elif capacity_reason == CapacityReason.ALL_BENCHED:
            message = "Backend in cooldown phase."
        elif capacity_reason == CapacityReason.NO_CANDIDATES:
            raise cold_start_error(model, retry_after_sec, retry_str, deployment_name)
        else:
            raise FirstError(
                f"Uncaught reject reason for status {admit_result.status}: {capacity_reason}.",
                info=info,
            )
        raise ServiceUnavailable(
            message + retry_str, retry_after_sec=retry_after_sec, info=info
        )

    raise FirstError(
        f"Uncaught admit_result status: {admit_result.status}.",
        info={"reject_reason": f"status:{admit_result.status.name.lower()}"},
    )


def cold_start_error(
    model: ModelConfig,
    retry_after_sec: int | None,
    retry_str: str,
    deployment_name: str | None = None,
) -> ServiceUnavailable:
    """
    503 for a model with no routable backend, with a startup ETA when known.

    Each pilot deployment carries its own `earliest_placed_at` and
    `last_startup_sec`, so the ETA is never computed by mixing one
    deployment's placement time with another's startup duration. A request
    pinned to one deployment only reports that deployment's outlook.

    When every deployment is on a cluster under maintenance, the maintenance
    notice replaces the startup outlook; otherwise any notices are appended.

    When no deployment can make progress and at least one is blocked (see
    `DeploymentConfig.blocked`), return `StartupBlocked` without Retry-After so
    clients stop instead of waiting for a start that will not happen.
    """
    reject_reason = f"capacity:{CapacityReason.NO_CANDIDATES.value}"
    now = datetime.now(timezone.utc)
    deployments = [d for d in model.deployments if deployment_name in (None, d.name)]
    etas = [eta for d in deployments if (eta := d.startup_eta_sec(now)) is not None]
    typical = [
        d.last_startup_sec for d in deployments if d.last_startup_sec is not None
    ]
    notices = maintenance_notices(deployments)
    all_in_maintenance = bool(deployments) and all(
        d.maintenance_notice for d in deployments
    )

    if all_in_maintenance and not any(d.incoming for d in deployments):
        return ServiceUnavailable(
            f"Model {model.name} is unavailable due to cluster maintenance: "
            + _format_notices(notices)
            + retry_str,
            retry_after_sec=retry_after_sec,
            info={
                "reject_reason": reject_reason,
                "startup_eta_sec": None,
                "typical_startup_sec": None,
                "maintenance_notices": notices,
            },
        )

    blocked = {d.name: d.blocked for d in deployments if d.blocked}
    stuck = [
        d for d in deployments if d.blocked or (d.maintenance_notice and not d.incoming)
    ]
    if blocked and len(stuck) == len(deployments):
        reasons = "; ".join(f"{name}: {why}" for name, why in blocked.items())
        return StartupBlocked(
            f"Model {model.name} cannot start: {reasons.rstrip('.')}."
            + maintenance_suffix(notices),
            info={
                "reject_reason": "capacity:blocked",
                "blocked_reasons": blocked,
                "maintenance_notices": notices,
            },
        )

    if etas and min(etas) > 0:
        message = f"Model {model.name} is starting; ~{min(etas):.0f}s until ready."
    elif etas:
        # Already past the last observed startup duration: don't claim "0s".
        message = f"Model {model.name} is starting and should be ready shortly."
    elif any(d.incoming for d in deployments):
        message = f"Model {model.name} is starting."
    elif typical:
        message = f"Model {model.name} is not running; a replica will be started."
    else:
        message = "Backend not available yet."

    if not etas and typical:
        message += f" Startup typically takes ~{min(typical):.0f}s."

    return ServiceUnavailable(
        message + maintenance_suffix(notices) + retry_str,
        retry_after_sec=retry_after_sec,
        info={
            "reject_reason": reject_reason,
            "startup_eta_sec": round(min(etas)) if etas else None,
            "typical_startup_sec": round(min(typical)) if typical else None,
            "maintenance_notices": notices,
        },
    )


def maintenance_notices(deployments: list[DeploymentConfig]) -> dict[str, str]:
    """Map each cluster under maintenance among `deployments` to its notice."""
    return {
        d.cluster_name: d.maintenance_notice
        for d in sorted(deployments, key=lambda d: d.cluster_name)
        if d.maintenance_notice
    }


def maintenance_suffix(notices: dict[str, str]) -> str:
    """Sentence appended to a 503 message naming clusters under maintenance."""
    return f" Cluster maintenance: {_format_notices(notices)}" if notices else ""


def _format_notices(notices: dict[str, str]) -> str:
    """`cluster: notice` pairs joined into one sentence."""
    return "; ".join(f"{c}: {n}" for c, n in notices.items()).rstrip(".") + "."


# Retirement errors are 410s whose `message` must answer the user's question on
# its own: chat UIs and coding agents surface only the message, never `info`.
# Paths are relative to the gateway's base URL, hence the leading "...".
FEDERATED_BASE_PATH = f"{API_PREFIX}/federated/v1"


def deployment_base_path(deployment_name: str) -> str:
    return f"{API_PREFIX}/deployments/{get_slug_from_name(deployment_name)}/v1"


def model_retired_error(model: ModelConfig) -> ModelRetired:
    return ModelRetired(
        f"Model '{model.name}' has been retired and is no longer available. "
        "Please switch to a different model; "
        f"GET ...{FEDERATED_BASE_PATH}/models lists the models available to you.",
        info={"model": model.name},
    )


def replacement_alternatives(
    config: RouterConfig,
    user: AuthUser,
    retired: RetiredDeployment,
    *,
    v1: bool = False,
) -> list[dict[str, str]]:
    """Filter explicit guidance by target ACLs; never resolve or contact a backend."""
    replacement = retired.replacement
    if replacement is None:
        return []
    model = config.models_by_name.get(replacement.model_name)
    if model is None or model.retired or not user_can_access_group(user, model):
        return []
    return [
        {
            "deployment": deployment.name,
            "cluster": deployment.cluster_name,
            "model": model.name,
            "base_path": (
                f"/resource_server/{deployment.cluster_name}/api/v1"
                if v1
                else deployment_base_path(deployment.name)
            ),
            "base_url": replacement.base_url,
        }
        for deployment in sorted(model.deployments, key=lambda d: d.name)
        if deployment.cluster_name == replacement.cluster_name
    ]


def deployment_retired_error(
    model: ModelConfig,
    retired: RetiredDeployment,
    *,
    subject: str,
    requested_base_path: str,
    alternatives: list[dict[str, str]],
) -> DeploymentRetired:
    """
    410 for a request pinned to a retired deployment of a still-listed model.

    `subject` names what was retired in the caller's terms (a deployment, or a
    cluster on the V1 routes); each alternative is a dict with `deployment`,
    `cluster` and `base_path` keys.
    """
    fix = (
        f"Change your client's base URL from ...{requested_base_path} to "
        f"...{FEDERATED_BASE_PATH}"
    )
    if retired.replacement and alternatives:
        replacement = retired.replacement
        if replacement.model_name == model.name:
            guidance = (
                f"Keep model '{model.name}' and change your client's base URL "
                f"to {replacement.base_url} for cluster '{replacement.cluster_name}'."
            )
        else:
            guidance = (
                f"Change both your client's model to '{replacement.model_name}' "
                f"on cluster '{replacement.cluster_name}' and its base URL to "
                f"{replacement.base_url}."
            )
        message = (
            f"{subject} has been retired. {guidance} "
            "Requests are not redirected or replayed."
        )
    elif retired.replacement:
        message = (
            f"{subject} has been retired, and no alternative deployment is currently "
            f"listed for you. GET ...{FEDERATED_BASE_PATH}/models lists the models available to you."
        )
    elif alternatives:
        pinned = ", ".join(f"...{a['base_path']}" for a in alternatives)
        message = (
            f"{subject} has been retired, but model '{model.name}' is still "
            f"available. {fix} to use any available deployment automatically, "
            f"or to one of: {pinned}."
        )
    else:
        message = (
            f"{subject} has been retired, and model '{model.name}' has no other "
            f"deployment online right now. {fix} to use the model wherever it "
            "is next available."
        )
    info = {
        "model": model.name,
        "retired_deployment": retired.name,
        "retired_cluster": retired.cluster_name,
        "federated_base_path": FEDERATED_BASE_PATH,
        "alternatives": alternatives,
    }
    if retired.replacement and alternatives:
        info.update(
            replacement_cluster=retired.replacement.cluster_name,
            replacement_model=retired.replacement.model_name,
            replacement_base_url=retired.replacement.base_url,
        )
    return DeploymentRetired(message, info=info)


def get_name_from_slug(slug: str) -> str:
    return slug.replace("~", "/")


def get_slug_from_name(name: str) -> str:
    return name.replace("/", "~")
