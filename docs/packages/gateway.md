# first_gateway

`first_gateway` is the user-facing server package. It runs on the Gateway VM
as two long-running processes:

- **apiserver** — the HTTPS API: authenticates requests, exposes the
  declarative plan/apply admin endpoints and resource-read views, and
  (per design) routes inference calls into the appropriate model replica.
- **controller-manager** — the reconciler stack that watches the Postgres
  resource tables and drives external state (HPC jobs, replicas, router
  config) toward the declared spec.

Both processes share a Postgres database and a Redis instance. See
[Control Plane vs Data Plane](../architecture/control-data-plane.md) for
how this fits into the larger system.

## Process entry points

| Process | Command |
|---|---|
| apiserver | `uvicorn first_gateway.apiserver.api:app --loop uvloop --http httptools` (one process per container, replicated by Compose; see `deploy/Dockerfile`) |
| controller-manager | `python -m first_gateway.controllers.manager` |
| certmanager CLI | `pilot-certmanager` (see [Certificate Manager](certmanager.md)) |

Both server processes acquire their shared connection pools through the
same `Settings.build_clients()` async context manager — wrapped by
`apiserver.api.lifespan` for the API, and by `controllers.manager.main`
for the controller manager. The resulting `ClientState` (httpx, Redis,
SQLAlchemy engine + sessionmaker, Globus auth + compute clients) is the
one object that every downstream layer is given.

## Subpackages

| Subpackage | What it does |
|---|---|
| `apiserver` | FastAPI app, auth, dependency wiring, route definitions. Lives in `apiserver/routes/`. |
| `controllers` | `Worker` base class + supervising `manager.main`. The framework is implemented; today `HealthObserver` and `RetentionSweeper` are registered (see [Controller Framework](../architecture/controllers.md) for the full design). |
| `database` | SQLAlchemy ORM (`models.py`) and Alembic migrations. Each `ResourceRow` subclass auto-registers into `resource_registry` so `plan_apply` can dispatch by `kind`. All relationships are `lazy="raise"`; callers must explicitly eager-load. See [Data Model](../architecture/data-model.md). |
| `platforms` | Adapters to specific HPC environments. `schedulers/globus_compute_pbs.py` (the only adapter shipped today). |
| `services` | Cross-cutting business logic kept out of API views — `plan_apply` (declarative config), `pilot_submitter` (builds the submit script and per-job `PILOT_*` overrides for the cluster's pre-staged pilot config, then calls the scheduler adapter), and `certmanager` (offline CLI for the mTLS PKI, not used by running services; see [Certificate Manager](certmanager.md)). |
| `settings.py` | Pydantic-based settings validation; loads from env vars (and `.env.*` files in dev). Defines `ClientState`. |

## Request lifecycle (apiserver)

1. One of the uvicorn replicas (uvloop + httptools), chosen by nginx, receives a request.
2. `log_request` middleware installs a `RequestContext` in a `ContextVar`
   for structured logging, and times the handler.
3. FastAPI dependency tree resolves: `get_state` exposes `ClientState`;
   `get_session` yields a per-request `AsyncSession` (commit-as-you-go);
   `get_auth_user` runs `AuthDispatcher.validate_access_token`, which routes
   the token to a recognized authenticator (e.g. AmSC), defaulting to Globus
   (Redis-cached introspection + group/policy/IdP checks); `get_admin_user`
   layers the admin-group check on top.
4. The route handler runs. `FirstError` / `TaskPending` / uncaught
   exceptions are normalized into JSON envelopes by app-level handlers.
5. After the response, `log_request` fire-and-forgets an access-log
   record and any
   `UserAuthEvent` from this request.

## Async-native by design

The gateway is fully async — SQLAlchemy async sessions, `redis.asyncio`,
async FastAPI handlers, and `asyncio`-based controller workers under a
supervising manager process. There is no sync I/O on the request path or
in any reconcile loop.

## Running locally

See the [Developer Guide](../getting-started/developer.md) for the local
Docker Compose stack, env-file layering, and end-to-end test commands.
