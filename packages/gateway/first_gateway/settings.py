from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import AsyncGenerator, Self

from globus_compute_sdk import Client as ComputeClient
from globus_sdk import ClientApp, ConfidentialAppAuthClient, GlobusAppConfig
from httpx import AsyncClient, Timeout
from pydantic import (
    BaseModel,
    SecretStr,
    computed_field,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict
from redis import exceptions as redis_errors
from redis.asyncio import BlockingConnectionPool
from redis.asyncio import Redis as AsyncRedis
from redis.asyncio.retry import Retry
from redis.backoff import ExponentialWithJitterBackoff
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from .database.redis.pubsub import RedisPubSub
from .database.redis.repo import RedisRepo
from .services.keycloak_client import KeycloakServiceTokenAuth


@dataclass
class ClientState:
    """
    Centralized, shared instances of connection-pooling client resources.
    """

    settings: "Settings"
    redis: AsyncRedis
    redis_repo: RedisRepo
    redis_pubsub: RedisPubSub
    db_engine: AsyncEngine
    db_sessionmaker: async_sessionmaker[AsyncSession]
    auth_client: ConfidentialAppAuthClient
    # Cluster credentials: only controller-manager holds them (the gateway
    # refuses to start with them, see apiserver/api.py).
    compute_client: ComputeClient | None
    keycloak_clients: dict[str, AsyncClient]


class GlobusAuthSettings(BaseSettings):
    app_id: str
    app_secret: SecretStr
    compute_client_id: str | None = None
    compute_client_secret: SecretStr | None = None
    policies: list[str] = []
    authorized_idp_domains: list[str] = []
    user_groups: list[str] = []
    admin_group: str
    authorized_groups_per_idp: dict[str, list[str]] = {}
    authorized_service_usernames: list[str] = []

    @model_validator(mode="after")
    def validate_global_gates(self) -> Self:
        if not self.policies:
            raise ValueError("Globus policies must not be empty")
        if not self.authorized_idp_domains:
            raise ValueError("Globus authorized_idp_domains must not be empty")
        unmatched = set(self.authorized_groups_per_idp) - set(
            self.authorized_idp_domains
        )
        if unmatched:
            # A misspelled key would leave the real domain without its group
            # restriction, admitting every identity from it.
            raise ValueError(
                "Globus authorized_groups_per_idp contains domains absent from "
                f"authorized_idp_domains: {', '.join(sorted(unmatched))}"
            )
        return self

    @computed_field  # type: ignore[prop-decorator]
    @property
    def policies_str(self) -> str:
        return ",".join(self.policies)

    @computed_field  # type: ignore[prop-decorator]
    @property
    def authorized_idp_domains_str(self) -> str:
        """
        For error message to hide restricted identity provided
        """
        idp_overlap = set(self.authorized_idp_domains) & set(
            self.authorized_groups_per_idp
        )
        if len(idp_overlap) == 0:
            return ", ".join(self.authorized_idp_domains)
        else:
            domains_string = [
                domain
                for domain in self.authorized_idp_domains
                if not domain in self.authorized_groups_per_idp
            ]
            return ", ".join(domains_string) + ", or providers with approved projects"


SECRET_FILE_PREFIX = "file://"


def read_secret_file(value: object) -> object:
    """
    Resolve an operator-set secret given as `file:///absolute/path` to the
    file's contents, so the secret can live in a mounted file instead of the
    environment (where `docker inspect` and `docker compose config` show it).
    Other values pass through unchanged.

    Settings only: manifests use SecretRef, whose env_var:// allowlist must not
    gain a file scheme (a manifest could then send any mounted file upstream).
    """
    if not isinstance(value, str) or not value.startswith(SECRET_FILE_PREFIX):
        return value
    path = Path(value.removeprefix(SECRET_FILE_PREFIX))
    if not path.is_absolute():
        raise ValueError(f"secret file path must be absolute: {str(path)!r}")
    try:
        secret = path.read_text().strip()
    except OSError as e:
        raise ValueError(f"cannot read secret file {str(path)!r}: {e.strerror}")
    if not secret:
        raise ValueError(f"secret file {str(path)!r} is empty")
    return secret


class KeycloakSettings(BaseSettings):
    base_url: str
    realm: str
    impersonation_client_id: str
    # The secret itself, or file:///run/secrets/keycloak/<name> (preferred)
    impersonation_client_secret: SecretStr
    audience: str
    requested_subject: str = "openinference_svc"
    ssl_verify: bool = True
    timeout: float = 10.0

    _secret_from_file = field_validator("impersonation_client_secret", mode="before")(
        read_secret_file
    )

    @property
    def token_url(self) -> str:
        return f"{self.base_url}/realms/{self.realm}/protocol/openid-connect/token"


class LogShippingSettings(BaseModel):
    """
    Where the health alerter finds the state of log shipping
    """

    prometheus_url: str = "https://prometheus:9090"
    prometheus_ca_crt_file: Path | None = Path("/run/secrets/pilot_ca.crt")
    # One status file per prompt shipper named here: a missing one is an alert.
    status_dir: Path = Path("/run/log-shipping")
    prompt_shippers: list[str] = ["v2"]


class GatewayErrorAlertSettings(BaseModel):
    """
    The health alerter's gateway-errors check: alert on the apiserver's own
    Prometheus counters (apiserver/metrics.py). Thresholds are first guesses,
    meant to be tuned.
    """

    prometheus_url: str = "https://prometheus:9090"
    prometheus_ca_crt_file: Path | None = Path("/run/secrets/pilot_ca.crt")
    # PromQL range every rule looks back over.
    window: str = "10m"
    # Gateway bugs: this many HTTP 500s in the window.
    min_500s: int = 5
    # An unhealthy deployment: at least this many failed attempts in the window,
    # making up at least this fraction of the attempts actually dispatched to it.
    upstream_min_errors: int = 20
    upstream_error_ratio: float = 0.25


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        # Auto-detect and layer variables for local development (outside of containers)
        env_file=(
            ".env.default",  # common
            ".env.local",  # development host
            ".env.secret",  # .gitignored secrets
        ),
        env_prefix="first_",
        env_nested_delimiter="__",
        case_sensitive=False,
        extra="ignore",
    )

    prompt_storage_dir: Path = Path("prompt-records")
    # The built admin console (packages/admin-console/dist), served by the
    # loopback-only control server at /admin-console/ when set.
    admin_console_dir: Path | None = None
    log_level: str = "INFO"
    # Per-logger overrides (for selective debugging):
    # FIRST_LOG_LEVELS='{"first_gateway.platforms.schedulers.graphql_pbs": "DEBUG"}'
    log_levels: dict[str, str] = {
        "first_gateway.platforms.schedulers.graphql_pbs": "INFO",
    }

    db_url: SecretStr
    redis_url: str
    # Redis connections per process. redis-py's default pool holds 100 and
    # raises MaxConnectionsError when they are all busy, which failed requests
    # under load (each request makes several admission/lease calls). This pool
    # waits up to `redis_pool_timeout` seconds for a free connection instead.
    redis_max_connections: int = 512
    redis_pool_timeout: float = 5.0
    # Ride out a Redis restart (e.g. an image upgrade) instead of failing
    # requests: a command that hits a dropped connection, a refused connect, or
    # a server still LOADING its RDB is retried on a fresh connection. With
    # full-jitter backoff min(cap, U(0,1) * base * 2^n), 10 retries cover about
    # 12-20 s (median 17 s) before the error surfaces. See build_redis.
    redis_retries: int = 10
    redis_retry_backoff_base: float = 0.1
    redis_retry_backoff_cap: float = 3.0
    # PING a pooled connection before use if it has been idle this long, so a
    # socket to a restarted server fails on the PING, not on the command.
    redis_health_check_interval: float = 10.0
    # The apiserver exits when its event loop has not run for this many
    # seconds, so the container restarts (apiserver/loop_watchdog.py). 0: off.
    loop_watchdog_timeout: float = 40.0

    globus: GlobusAuthSettings
    data_staging_globus_collection_id: str = ""
    # Transfer-only confidential client with access-manager on the staging
    # collection (gateway only). Unset: the staging route returns 503.
    data_staging_client_id: str | None = None
    data_staging_client_secret: SecretStr | None = None
    # Pilot mTLS: the CA that signs pilot server certs, and this service's own
    # client identity. Compose decides which role's cert is mounted here.
    pilot_ca_crt_file: Path = Path("/run/secrets/pilot_ca.crt")
    pilot_client_crt_file: Path = Path("/run/secrets/pilot_client.crt")
    pilot_client_key_file: Path = Path("/run/secrets/pilot_client.key")
    health_slack_bot_token: SecretStr | None = None
    health_slack_channel: str | None = None
    gateway_health_url: str = "http://127.0.0.1/health"
    log_shipping: LogShippingSettings | None = None
    # Unset: no gateway-errors alerts (Compose sets it for controller-manager).
    gateway_error_alerts: GatewayErrorAlertSettings | None = None
    # The apiserver's Prometheus /metrics port (internal only). Unset: off.
    apiserver_metrics_port: int | None = None

    keycloak_clients: dict[str, KeycloakSettings] = {}

    def _build_compute_client(self) -> ComputeClient | None:
        """The Globus Compute client, if configured (controller-manager only)."""
        secret = self.globus.compute_client_secret
        if secret is None or not secret.get_secret_value():
            return None
        if not self.globus.compute_client_id:
            raise ValueError(
                "FIRST_GLOBUS__COMPUTE_CLIENT_SECRET is set without "
                "FIRST_GLOBUS__COMPUTE_CLIENT_ID"
            )
        return ComputeClient(
            app=ClientApp(
                client_id=self.globus.compute_client_id,
                client_secret=secret.get_secret_value(),
                # Not the default JSON file under ~/.globus: the container's
                # root is read-only, and a client-credentials app can always
                # get new tokens, so none are written to disk.
                config=GlobusAppConfig(token_storage="memory"),
            ),
            do_version_check=False,
        )

    def build_redis(self) -> AsyncRedis:
        """A Redis client whose pool waits for a free connection when full, and
        whose commands retry through a Redis restart.

        Retrying a command whose reply was lost runs it twice; the hot-path
        Lua scripts are idempotent per request_id (see database/redis/lua).
        Pub/sub connections reconnect and resubscribe under the same policy.
        """
        pool = BlockingConnectionPool.from_url(
            self.redis_url,
            max_connections=self.redis_max_connections,
            timeout=self.redis_pool_timeout,
            decode_responses=True,
            retry=Retry(
                ExponentialWithJitterBackoff(
                    base=self.redis_retry_backoff_base,
                    cap=self.redis_retry_backoff_cap,
                ),
                retries=self.redis_retries,
                # BusyLoadingError subclasses ConnectionError; listed so a
                # server returning LOADING stays retried if that ever changes.
                supported_errors=(
                    redis_errors.ConnectionError,
                    redis_errors.TimeoutError,
                    redis_errors.BusyLoadingError,
                ),
            ),
            health_check_interval=self.redis_health_check_interval,
        )
        return AsyncRedis.from_pool(pool)  # aclose() also closes the pool

    @asynccontextmanager
    async def build_clients(self) -> AsyncGenerator[ClientState, None]:
        """
        Initializes shared client resources
        """
        engine = create_async_engine(
            self.db_url.get_secret_value(),
            pool_size=5,
            max_overflow=10,
        )
        sessionmaker = async_sessionmaker(engine, expire_on_commit=False)

        redis = self.build_redis()
        await redis.ping()
        try:
            yield ClientState(
                settings=self,
                db_engine=engine,
                db_sessionmaker=sessionmaker,
                redis=redis,
                redis_repo=RedisRepo(redis),
                redis_pubsub=RedisPubSub(redis),
                auth_client=ConfidentialAppAuthClient(
                    self.globus.app_id, self.globus.app_secret.get_secret_value()
                ),
                compute_client=self._build_compute_client(),
                keycloak_clients={
                    name: AsyncClient(
                        auth=KeycloakServiceTokenAuth(cfg),
                        verify=cfg.ssl_verify,
                        timeout=Timeout(cfg.timeout),
                    )
                    for name, cfg in self.keycloak_clients.items()
                },
            )
        finally:
            await redis.aclose()
            await engine.dispose()
