# Developer's Guide

This guide explains how FIRST is built: the concepts, the main components, and
the design ideas you need to work on the codebase. It assumes you have read the
[root README](https://github.com/argonne-lcf/FIRST/blob/firstv2/README.md),
which gives the one-page overview of the system.

- Running and operating a deployment is covered in the [Admin's Guide](admin-guide.md).
- Calling the service as a client is covered in the [User's Guide](user-guide.md).

## Contents

1. [Concepts](#1-concepts)
2. [Repository layout](#2-repository-layout)
3. [Local development](#3-local-development)
4. [The data plane](#4-the-data-plane)
5. [Declarative configuration and the data model](#5-declarative-configuration-and-the-data-model)
6. [The controller framework](#6-the-controller-framework)
7. [The controllers](#7-the-controllers)
8. [The pilot system](#8-the-pilot-system)
9. [Structured logging](#9-structured-logging)
10. [Design rationale](#10-design-rationale)
11. [Future work](#11-future-work)

---

## 1. Concepts

FIRST is a gateway in front of inference engines spread across several
heterogeneous clusters. It is split into two planes:

- The **data plane** is the path an inference request takes: client → host
  nginx → API server → model backend. It must stay up.
- The **control plane** is everything that configures, launches, scales, and
  health-checks models: admin plan/apply, the controller manager, scheduler
  adapters, and pilot jobs.

The two planes meet in one place: the **router config** in Redis. The control
plane publishes the set of healthy backends for each model; every API server
holds an in-memory snapshot of it and routes against that snapshot. The
controller manager can crash or restart without interrupting traffic. Requests
keep flowing against the last published config, and only changes to the fleet
wait for it to return.

![System architecture](images/Diagrams-System.drawio.svg)

The vocabulary:

| Term | Meaning |
|---|---|
| **Endpoint** | A task-specific route, such as `POST /api/federated/v1/chat/completions`. It names the task, not the model. |
| **Model** | The canonical name users put in the request body. A Model also carries policy: its access group, per-user quotas, and supported endpoints. |
| **Cluster** | A group of deployments that share a platform, typically one HPC system. A cluster with a `pilot_system` can run pilot jobs. |
| **Deployment** | How backends for a model come to exist on a cluster. A model can have many. |
| **Backend** | One routable instance of a deployment, with a live URL. |
| **Pilot job** | A scheduler job that holds GPU nodes and runs the `first-pilot` agent. It is a GPU pool, not a container for one model. |
| **Replica** | One running copy of a `PilotDeployment` inside a pilot job. Each ready replica is a backend. |

There are two deployment types:

- A **`StaticDeployment`** is a fixed URL for one backend that someone else
  operates. FIRST only health-checks it and routes to it.
- A **`PilotDeployment`** is a recipe for launching replicas on HPC nodes.
  FIRST owns the whole lifecycle: launch, place, autoscale, drain, and replace.

Both reduce to the same thing before they reach the router: a list of live
backend URLs. A new deployment mechanism only has to honor that contract, and
it needs no change to the data plane or the client API.

## 2. Repository layout

The repository is a [uv workspace](https://docs.astral.sh/uv/concepts/projects/workspaces/).
Packages are split by where they run, so each role installs only what it needs:

| Package | Import name | Runs on | Purpose |
|---|---|---|---|
| `packages/common` | `first_common` | Everywhere | Shared schemas (resource specs, pilot wire types, scheduler interface, log events) and the error hierarchy |
| `packages/gateway` | `first_gateway` | Gateway VM | API server and controller manager |
| `packages/pilot` | `first_pilot` | HPC compute nodes | Pilot agent, one per scheduler job |
| `packages/client` | `alcf_ai` | User machines | Python SDK and `alcf-ai` CLI |
| `packages/admin-console` | (TypeScript) | Browser | Read-only admin UI served by the controller manager; see its `CLAUDE.md` |

```text
first_gateway/
├── apiserver/          FastAPI app: auth, dependencies, inference service, routes/
├── admin/              first-admin CLI
├── controllers/        Controller framework and the manager process
│   └── workers/        Every controller, observer, and the health alerter
├── database/           SQLAlchemy models, Alembic migrations
│   └── redis/          Key builder, router config, admission controller (+ lua/), RedisRepo
├── platforms/
│   └── schedulers/     SchedulerAdapter implementations (Globus Compute PBS, GraphQL PBS)
├── services/           Logic factored out of views: plan_apply, pilot_submitter,
│                       pilot_control (mTLS client), orchestration, usage, staging, certmanager
├── log_config.py       Logging configuration
└── settings.py         Settings (env loading) and ClientState (shared clients)

first_common/
├── errors.py           FirstError hierarchy, shared by the gateway and the SDK
└── schema/
    ├── resources/      spec.py (admin Specs), read.py (API responses),
    │                   runtime.py (Redis-backed state), plan_apply.py
    ├── pilot.py        Gateway ⇄ pilot wire types and PilotRuntimeConfig
    ├── base_scheduler.py  SchedulerAdapter ABC
    └── structured_logs.py RequestLog, ResponseLog, InferenceLog

first_pilot/
├── control_api.py      Entrypoint and the pilot's FastAPI control API
├── nginx_manager.py    Renders and reloads the node's NGINX
├── replica_manager.py  GPU inventory and replica placement on the node
├── replica.py          One replica: subprocess and health-check loop
└── node_checks.py      Node admission checks
```

Both gateway processes build their connection pools through one async context
manager, `Settings.build_clients()`, which yields a `ClientState` (HTTP
clients, Redis, the SQLAlchemy engine and sessionmaker, Globus clients). Every
layer below is handed that one object. The gateway is fully async: async
SQLAlchemy sessions, `redis.asyncio`, async handlers, and asyncio workers. All
ORM relationships are `lazy="raise"`, so callers must eager-load explicitly.

## 3. Local development

### Prerequisites and setup

You need uv, Docker with Compose, libpq/psql, and NGINX (for the pilot
integration tests).

```bash
make install-dev      # uv sync --all-groups + pre-commit hooks
make pki              # throwaway dev CA and certificates in pki/
make compose-up       # build and start the dev stack
```

Create `.env` at the repo root:

```ini
COMPOSE_FILE=deploy/compose.yaml:deploy/compose.dev.yaml
COMPOSE_PROJECT_NAME=first
inference_base_url=http://localhost:8000/api    # lets alcf-ai target the local stack
```

Copy `.env.gateway.example` and `.env.controller.example` to
`.env.secret.gateway` and `.env.secret.controller` and fill in the Globus app
credentials. Host-run processes (a controller run outside Compose,
`first-admin`, scripts) read `.env.secret`, which needs at least
`FIRST_GLOBUS__APP_ID` and `FIRST_GLOBUS__APP_SECRET`. When working in a git
worktree, symlink these gitignored files from the main checkout.

The dev stack serves the API at <http://localhost:8000> and the admin API and
console at <http://localhost:9100>. Try it end to end:

```bash
alcf-tokens login
first-admin apply tests/resource_specs/baseline/
alcf-ai --base-url http://localhost:8000/api models ls
docker compose logs inference-gateway --since=1m
```

### Quality checks and tests

```bash
make format && make lint-fix && make mypy && make test
```

The tests need Postgres and Redis: `make db-up` starts them (the dev Compose
stack also works). The `template_db` fixture runs `alembic upgrade head` once,
so tests see exactly the production schema. Shared fixtures live in
`tests/fixtures/`. If another process is already running tests against the
same containers, they will collide; use private containers instead.

Two opt-in suites never run in `make test`:

- `tests/live/` drives a real dev stack, including chaos upstreams and crash
  recovery. See `tests/live/README.md`.
- `tests/load/` is a closed-loop load generator. See `tests/load/README.md`.

### Schema changes

Production is deployed, so every schema change is a new Alembic revision. Never
edit an existing one.

```bash
# edit first_gateway/database/models.py, then:
make db-up
make migration m="short description"
```

Review the generated file: autogenerate misses triggers, functions, and data
migrations. Migrations must work with both the old and new code, because old
replicas keep serving during a rollout. Drop or rename a column one release
after the code stops using it. When admin API schemas change
(`first_common/schema/resources/read.py`), run `make admin-sdk` to regenerate the
console's typed client.

### Settings and env files

`Settings` is a Pydantic `BaseSettings`. Variables use the `FIRST_` prefix and
`__` for nesting: `settings.db_url` is `FIRST_DB_URL`, and
`settings.globus.app_id` is `FIRST_GLOBUS__APP_ID`. Environment variables
always win.

- **Inside Compose**, each container gets its variables from `env_file`
  entries and never reads a `.env.*` file itself. The base Compose file loads
  `.env.default` and the service's own secret file. The dev overlay adds
  `.env.compose` (in-network hostnames, dev DB credentials), and the prod
  overlay adds `.env.prod`.
- **On the host**, `Settings` layers `.env.default`, `.env.local` (which points
  at the published `localhost:5433` and `localhost:6380`), and `.env.secret`.
  The API server is the exception: it reads `.env.secret.gateway` instead,
  because the gateway refuses to start with cluster credentials (see
  [secrets scoping](admin-guide.md#secrets-are-scoped-per-service)).

### Reaching real clusters from a laptop

To drive real backends from a laptop with no route to the HPC systems, add the
tunnel overlay (`deploy/compose.tunnel.yaml`) and set `TUNNEL_SSH_TARGET` in
`.env`. Then run `make attach-tunnel` once to enter your one-time password. The
overlay injects `*_PROXY` variables into the gateway, controller, and
Prometheus. The backend client honors `ALL_PROXY` and `HTTPS_PROXY`, and
`NO_PROXY` may list CIDR networks.

---

## 4. The data plane

The API server runs as several identical uvicorn processes (one per container,
four replicas). Each holds its own config snapshot and connection pools, and
they coordinate only through Redis.

### API surface

Route suffixes are chosen so official SDKs work by setting only `base_url`.
The OpenAI SDK appends `/chat/completions` to a base ending in `/v1`, and the
Anthropic SDK appends `/v1/messages`.

| Prefix | Purpose |
|---|---|
| `/api/federated/v1/{endpoint}` | Inference, routed across every deployment of the model |
| `/api/deployments/{slug}/v1/{endpoint}` | Inference pinned to one deployment (`slug` is the name with `/` → `~`) |
| `/api/catalog/v1/...` | User-facing catalog: models, deployments, clusters, access groups |
| `/api/data/v1/staging` | Data-staging area for task models |
| `/resource_server/...` | Legacy v1 compatibility routes (see the [appendix](appendix-v1-migration.md)) |
| `/api/health`, `/health` | Liveness: public, and on-host |

Endpoints include `chat/completions`, `responses`, `messages`, `embeddings`,
and `models`. Non-LLM endpoints include `promptable-segmentation`,
`segmentation`, and `triton-rpc`. The endpoint comes from the URL; the model
comes from the body. The admin API (`/control/v1`, the full `/catalog/v1`, and
the admin console) is served by the **controller manager** on port 9100. It is
never served by the API server.

### The request pipeline

```text
auth → classify → route → admit → proxy → settle
```

1. **Authenticate and authorize.** `get_auth_user` validates the Globus token,
   using introspection cached in Redis and checking the global identity gates.
   The user's groups and domain are then intersected with the model's access
   group from the snapshot. There is no database lookup.
2. **Classify.** The body is parsed once to read `model`, `stream`, and the
   token limit. The original bytes are kept for forwarding. FIRST does no
   schema validation beyond what routing needs; enforcing the API dialect is
   the backend's job.
3. **Route.** The candidates are every backend of the model (federated) or of
   one deployment (pinned). Each backend's weight is its deployment's
   `router_params.weight`, so a deployment's share is its weight times its
   backend count. Candidates are drawn by weighted random sampling.
   Best-effort sticky sessions (`Model.sticky_session_duration_min`) prefer
   the backend a session used last.
4. **Admit.** One atomic Lua script checks the user's quotas, then backend
   capacity, then reserves a slot (see below).
5. **Proxy.** Bytes are forwarded unmodified and streamed back chunk for chunk.
6. **Settle.** Token usage is read from the response, the reservation is
   corrected to actual usage, and an `InferenceLog` is emitted.

No Postgres query happens anywhere on this path.

### Router config

`database/redis/router_config.py` defines `RouterConfig`, the contract between
the planes. The router config observer rebuilds it from Postgres, writes it as
one blob, and publishes on `cfg:changed`. Each API server's
`RouterConfigManager` reloads on notification (with a polling fallback) and
swaps its snapshot atomically. In-flight requests keep the snapshot they
started with.

- A backend is published only when it is actually warm (it has passed its
  health check).
- Backend IDs come from a Postgres autoincrement key and are never reused. Redis
  state keyed by backend ID can therefore never haunt a relaunched backend.
- A model is matched by its `name` or any of its `aliases`.
- Replicas that are not ready or are draining, and unhealthy static
  deployments, are excluded. A deployment with no routable backends is still
  listed, carrying its maintenance notice or startup progress, so the data
  plane can explain the 503 (startup ETA, or the cluster's notice).
- A cluster's `maintenance_notice` does not remove healthy backends. The
  controllers add no replicas there while it is set, and treat failures on
  that cluster as expected rather than counting them.

### Admission control

Several workers share one Redis instance, so every check-and-update must be
atomic or two workers could pass the same check. Four Lua scripts in
`database/redis/admission` are the **only writers** of admission state. All
keys are built by `database/redis/keys.py` and passed in through `KEYS[]`.

| Script | Purpose |
|---|---|
| `admit` | Check quotas, then capacity; choose a backend; write the reservation |
| `settle` | Reverse a reservation exactly; correct the token bucket; update token-estimate EWMAs |
| `renew` | Extend lease deadlines of in-flight requests (batched, every ~10 s) |
| `record_error` | Count upstream errors and bench a failing backend |

`admit` checks quotas first, so a user over their fair share never shows up as
demand:

```text
user concurrency ≥ max_user_concurrency      → 429 (quota)
request-rate bucket empty                    → 429 + Retry-After (quota)
token-rate bucket empty                      → 429 + Retry-After (quota)
for each candidate in router order:
    benched (errors ≥ cooldown_threshold)    → skip
    inflight ≥ max_backend_concurrency       → skip
    otherwise                                → admit on this backend
no backend chosen                            → 503 + Retry-After (capacity), counted as demand
```

The main keys:

| Key | Holds |
|---|---|
| `rt:model:{model}:inflight` | Hash of backend → in-flight count, one hash per model |
| `rt:model:{model}:rejects` | Total in-flight, monotonic capacity-reject counter, last reject time (autoscaler input) |
| `rt:backend:{id}:errors` | Error counter whose TTL doubles as the cooldown/bench timer |
| `rt:reserve:{request_id}` | The reservation: what the request holds, so `settle` can reverse it exactly |
| `rt:deadlines` | Sorted set of lease deadlines for every live reservation |
| `quota:{model}:{user}:tokens` / `:rpm` | GCRA theoretical arrival time for each bucket |
| `quota:{model}:{user}:inflight` | Per-user concurrency |

**Quotas use GCRA**, a leaky bucket that stores one timestamp per key. The
refill rate comes from `tpm` and `rpm`, and the depth from `burst_tokens` and
`burst_requests`. Idle periods accrue credit, which suits agentic traffic: a
long think followed by a large tool result. On rejection the script returns
the seconds until the request would conform, and stock SDKs honor the
resulting `Retry-After`. A rate of `0` disables that bucket.

**Reserve, then settle.** `admit` reserves an estimate: the prompt size scaled
by the user's measured characters-per-token, plus `max_tokens`. `settle`
corrects the bucket by `actual − estimated`. Without the reservation, N
concurrent agent requests could all pass the token check before any of them
reported usage. Non-LLM endpoints reserve zero tokens and are admitted on
concurrency and request rate only.

`settle` is idempotent; once the reservation is gone it does nothing. The
request's `finally` block settles almost every request inline, so the user's
concurrency slot is freed before their next request on the same connection. A
sweeper settles reservations whose lease lapsed, such as those of a crashed
worker. A unary request costs three Redis round trips: the token cache, `admit`,
and `settle`.

### Proxying and transport

Each worker keeps one `BackendClient` (an aiohttp session and pool) per backend
in `apiserver/backend_client_manager.py`. Clients are created and retired as
backends enter and leave the config, and never per request, because the mTLS
handshake is expensive. aiohttp replaced httpx on this path after load testing
showed httpcore's pool dominating CPU. The controller and pilot-control
clients still use httpx, since they make few calls.

| Setting | Value | Why |
|---|---|---|
| `sock_connect` / `connect` | 5 s / 10 s | Fail fast on a firewall or mTLS problem |
| `sock_read` | 900 s | Inactivity per read, not a total deadline; covers a long silent prefill |
| `total` | none | A stream making progress may run indefinitely |
| keepalive | 30 s client-side, under NGINX's 300 s | The client always expires idle connections first, which avoids reuse races |
| TCP keepalive, `TCP_USER_TIMEOUT` | 60 s | Detect half-open connections to dead nodes |
| `Accept-Encoding` | `identity` | Never let an upstream compress a token stream |

Timeouts are layered so the gateway always times out first: compute-side NGINX
reads for 920 s and the gateway for 900 s. vLLM's embedded uvicorn defaults to a
5 s keep-alive, which defeats pooling, so launch templates should raise it
(`VLLM_HTTP_TIMEOUT_KEEP_ALIVE=120`).

The proxy is pure passthrough. It strips the scope prefix, maps the path to the
backend's API, swaps in the backend's credentials, and relays response bytes
as received. The one exception is OpenAI chat streaming without
`stream_options.include_usage`. There, the gateway injects that option so it can
meter usage, then drops the trailing usage chunk before it reaches the client.

**Retries** are safe only before the first byte reaches the client:

| Condition | Action |
|---|---|
| No connection could be made | Two more connect attempts, then record an error and try another backend (up to 3) |
| 502/503/504 from NGINX, nothing relayed yet | Try another backend |
| Read timeout on a task endpoint | Do not retry: the GPU probably did the work |
| Any error after the first streamed byte | Never retry; surface an error event in the stream |

`record_error` acts as a per-backend circuit breaker. `cooldown_threshold`
errors within `cooldown_window_sec` bench the backend for `cooldown_bench_sec`.
A recovered backend rejoins on its own, and a truly dead one fails its health
check and is replaced by the control plane.

**Streaming** hands a generator over the open upstream response to
`StreamingResponse`. Starlette always finalizes that generator, including on
client disconnect. Its `finally` closes the upstream (vLLM then aborts the
generation and frees the GPU) and settles inside an `anyio.CancelScope(shield=True)`,
because a bare `await` in a cancelled task is cancelled again immediately.

**Usage metering** tees the response stream. A byte-level prefilter parses only
the frames that can carry usage: the Anthropic `message_start` and final
`message_delta`, the OpenAI chat usage chunk, and Responses'
`response.completed`. That is one to three JSON parses per request. A request
that ends with no usage is settled on its estimate and flagged as estimated.

### Error semantics

The status code tells the caller, and the alerting, whose fault a failure is:

| Status | Meaning | `InferenceLog.outcome` |
|---|---|---|
| backend 4xx | Passed through unchanged | `upstream_rejected` |
| 429 + `Retry-After` | User quota exceeded | `admission_rejected` |
| 503 + `Retry-After` | No backend tried: cold start, saturated, all benched, maintenance | `admission_rejected` |
| 502 | A backend was tried and failed on every attempt | `upstream_error` |
| 504 | As 502, but every attempt timed out | `upstream_error` |
| 500 | A gateway bug | `gateway_error` |
| 410 | Model or deployment retired | — |

A cold-start 503 carries `startup_eta_sec` in `error.info`, which the SDK turns
into a countdown. The ETA comes from the deployment: whether a backend is
already starting, its expected startup time, and whether there is capacity to
start one.

### Process model

Each gateway container runs one `uvicorn --loop uvloop --http httptools`, and
Compose runs four replicas. nginx balances requests, not connections, across
them (`least_conn`). The design avoids running several workers behind one
shared socket: with long-lived keepalive connections from nginx, one worker
ends up serving most of the traffic. Because gunicorn's heartbeat is gone,
`apiserver/loop_watchdog.py` exits a process whose event loop has been blocked
for `FIRST_LOOP_WATCHDOG_TIMEOUT` seconds, and Compose restarts it. Scale replicas
on CPU (JSON and TLS work), not on concurrency.

---

## 5. Declarative configuration and the data model

### Spec and Status

Every resource is split into a **Spec**, written only by admins through
plan/apply, and a **Status**, written only by controllers. A field lives in
exactly one half. A `StaticDeployment`'s `api_url` is Spec and its `health` is
Status. This gives every field a single writer and lets admin reads show
requested and actual state side by side.

### Plan and apply

`first-admin plan` and `apply` send a set of manifests to the control API:

1. `POST /control/v1/plan` returns a `ResourceChangePlan` (`previous_version`,
   `to_add`, `to_update`, `to_delete`, `no_change`).
2. `POST /control/v1/apply` sends the manifests together with the approved plan.

`services/plan_apply.apply_plan` inserts a new `ConfigVersion` row keyed
`previous_version + 1`. If another admin committed in between, the primary key
collides and the apply fails with 409. That is optimistic concurrency for free.
It then recomputes the plan inside the locked transaction and aborts if the
plan differs from the approved one. Creates, updates, and deletes dispatch
through `models.resource_registry`, where each `ResourceRow` subclass registers
by kind. Adding a resource kind therefore means defining a Spec and a
`ResourceRow`. Each `ConfigVersion` stores a JSONB snapshot of its changes for
audit.

Resources are matched by `kind` and `name`. Changing a name is not a rename:
it deletes the old resource and creates a new one. By default the manifest set
is the complete catalog, and anything missing is deleted; `--no-prune` limits
the apply to the given resources. Validation happens at plan time: references
must resolve, every launch template is rendered against a sample context, and
every deployment is resolved against its template. Applying a spec change
resets that resource's reconcile backoff.

### Storage

Each resource is one Postgres table (schema `first`) whose columns are the
union of its Spec and Status. Embedded value objects such as `LaunchSpec`,
`RouterParams`, and status blobs are JSONB columns. Every table has a `uid`
integer primary key and a unique string `name`. Foreign keys point at the
parent's `name`, so manifests stay human-readable, while the `uid` still
distinguishes a re-created resource from its predecessor.

```mermaid
erDiagram
    ACCESS_GROUP ||--o{ MODEL : authorizes
    MODEL ||--o{ PILOT_DEPLOYMENT : "is served by"
    MODEL ||--o{ STATIC_DEPLOYMENT : "is served by"
    CLUSTER ||--o{ PILOT_DEPLOYMENT : hosts
    CLUSTER ||--o{ STATIC_DEPLOYMENT : hosts
    CLUSTER ||--o{ PILOT_JOB : "runs on"
    LAUNCH_TEMPLATE ||--o{ PILOT_DEPLOYMENT : "launches"
    PILOT_DEPLOYMENT ||--o{ PILOT_REPLICA : "scales to"
    PILOT_JOB |o--o{ PILOT_REPLICA : "places (nullable)"
```

| Resource | Written by | Notes |
|---|---|---|
| `AccessGroup` | Admin | Globus groups and email domains |
| `Model` | Admin | Access group, endpoints, aliases, usage limits, demand-signal config, retirement |
| `Cluster` | Admin; Status by controllers | Health check, maintenance notice, optional `PilotConfig` |
| `LaunchTemplate` | Admin | Jinja2 serve/stop scripts, typed parameters, lifecycle defaults |
| `PilotDeployment` | Admin; Status by controllers | `launch_spec`, router params, autoscaling; Status: `desired_replicas`, `state`, `consecutive_launch_failures` |
| `StaticDeployment` | Admin; Status by controllers | `api_url`, `api_key` (`env_var://FIRST_UPSTREAM_KEY_*`), optional mTLS; Status: `health` |
| `PilotJob` | Controllers only | Scheduler job ID and state, `manager_url`, GPU inventory, claimed GPUs, `idle_since` |
| `PilotReplica` | Controllers only | Nullable FK to its pilot job (pending until placed), claimed GPUs, `state`, `model_url` |
| `ConfigVersion` | Apply | Audit row per successful apply |

Pilot jobs and replicas have no Spec. They are created and destroyed by
controllers in response to demand. A pilot job has no foreign key to a
deployment because it can host replicas of several deployments. High-churn
facts (in-flight counts, last health-check time, pilot reachability samples)
live in Redis and are read as `<Entity>Runtime` models
(`first_common.schema.resources.runtime`) through `RedisRepo`. Keeping them out
of Postgres avoids hammering rows and the WAL.

Resource schemas enforce several security boundaries themselves, not by
convention. `ip_allowlist` rejects `/0` and networks wider than IPv4 `/24` or
IPv6 `/64`. `max_nodes_per_job` caps every pilot job. Static API keys must be
`env_var://FIRST_UPSTREAM_KEY_*` and require `https`. A pilot cluster's name
must be a DNS label, because it becomes part of the TLS name.

---

## 6. The controller framework

The controller manager (`python -m first_gateway.controllers.manager`) is one
asyncio process that hosts every controller as one or more coroutines. One
process is enough for thousands of resources.

### Single manager

The manager is the only writer of controller-owned fields, so at most one may
run. At startup it claims a singleton lease row in Postgres
(`controllers/lease.py`), or exits so Docker restarts it. It renews the lease
every 10 s and calls `os._exit(1)` after two consecutive failed renewals.

### Level-triggered reconcile loops

```text
loop forever:
    beat()
    ids = SELECT uid FROM <table> WHERE <list_actionable predicate>
    for id in ids:
        reconcile(id)          # one step, then write back
        beat()
    wait for poll_interval (default 30 s) or a Redis wakeup
```

Every reconcile reads fresh state from Postgres, takes **one** step, and writes
it back. Crashes, missed events, and duplicate events are all recovered by the
next pass. Redis pub/sub (`WakeupDispatcher`) only shortens the wait. The full
resync is what guarantees correctness.

The rules for a reconcile function:

- **Act on what is, not what changed.** Cache nothing across reconciles.
- **Make every external side effect idempotent.** PBS has no idempotency key, so
  jobs get deterministic names (`<job_name_prefix><name>`). The controller
  queries the scheduler first and submits only if the job is absent.
- **Write premised updates.** Several controllers write disjoint columns of the
  same row, so a single `version` column is too coarse. Instead, an update
  flushes only its own columns and puts the premises of its decision in the
  `WHERE` clause, often using `IS DISTINCT FROM`. Zero rows updated means the
  premise went stale. The reconcile raises `StaleReconcile`, and the next pass
  retries on fresh state. Keep transactions short and single-resource; lock
  multiple rows in `uid` order.

Subclass `Controller` (`controllers/controller.py`), set `resource_type`, and
implement `list_actionable(sess)` and `reconcile(sess, uid)`. An **observer** is a
plain `Worker` subclass that periodically syncs external state into the database.
Each loop registers its own named heartbeat, and the manager restarts a worker
when any of its beats goes stale.

### Backoff on the row

Retry state lives on the resource, in `ResourceRow` columns: `reconcile_failures`,
`reconcile_last_error`, and `reconcile_retry_at`. A failure increments the
count and schedules an exponential retry, capped at one hour. A success resets
them. A persistently broken resource is therefore retried hourly forever, so
transient breakage heals itself and nothing is abandoned. Applying a spec
change, or running `first-admin reconcile-reset`, resets the state immediately.

Two domain-specific counters are kept separate because their faults are
external:

- `PilotDeployment.consecutive_launch_failures` counts replicas that failed to
  start: a transition from `placed`/`launching` to `error` or `start_timeout`,
  or a launcher 400. Above `max_consecutive_launch_failures`, the autoscaler pins
  `desired_replicas` to 0. A replica reaching `ready`, or a spec change, resets
  it.
- `Cluster.pilot_start_failures` counts pilot jobs that reached `exiting` or
  `gone` without ever publishing a manager endpoint. Such a failure usually
  points at the cluster, not the deployment. At
  `max_consecutive_pilot_start_failures` (default 3), the cluster **latches**:
  new pilot submissions halt, while placement onto existing pilots continues.
  Only `first-admin reconcile-reset Cluster.<name>`, or an apply that changes
  the cluster, clears it. Intentional deletions and jobs lost during maintenance
  are not counted.

### Soft delete and retention

Declarative resources are hard-deleted. Deleting a cluster cascades to its pilot
jobs, and deleting a deployment cascades to its replicas. Pilot jobs and
replicas use the `SoftDeletable` mixin, so about a week of history stays visible
for postmortems:

1. A controller sets `scheduled_deletion_at`.
2. The owning controller cleans up (terminates the job, stops the replica), then
   sets `deleted_at`.
3. The retention sweeper hard-deletes rows past the retention window.

### Manager endpoints and metrics

Port 9100 serves `/healthz` (all heartbeats fresh), `/metrics`, and `/controllers`
(per-worker status, beats, errors, and restarts). It also serves the admin API,
the admin console, and Prometheus discovery. Metrics include
`controller_reconcile_total{outcome}`, `controller_reconcile_duration_seconds`,
`controller_poll_interval_used_fraction` (approaching 1 means the controller is
falling behind), `controller_actionable_rows`, `controller_worker_restarts_total`,
and `controller_premised_update_stale_total`.

---

## 7. The controllers

From cold start to live traffic, a model passes through this chain:

![Controllers in the controller manager](images/Controller-Manager.drawio.svg)

1. The **autoscaler** raises `desired_replicas`.
2. The **replica reconciler** inserts the missing `PilotReplica` rows.
3. The **replica placer** bin-packs each replica onto a pilot job, or creates a
   new pending job.
4. The **pilot job controller** submits the job through the scheduler adapter.
5. The **pilot job observer** sees it running and discovers the pilot's manager URL.
6. The **replica launcher** calls the pilot's `start-replica`.
7. The **replica observer** polls the pilot until the replica is healthy.
8. The **router config observer** publishes the backend, and the API servers
   start routing to it.

Wakeups chain these steps, so startup takes the time of the slow parts
(scheduler queue, model load), not eight polling intervals.

| Worker | Kind | Responsibility |
|---|---|---|
| Health observer | Observer | Polls `Cluster` and `StaticDeployment` health checks; writes `health` on transitions |
| Router config observer | Observer | Rebuilds the whole router config from Postgres and publishes it to Redis |
| Pilot job observer | Observer | Syncs scheduler state; discovers manager URLs; reaps orphan jobs; counts pilot start failures |
| Pilot replica observer | Observer | Polls each pilot's `/status`; syncs replica state, inventory, pilot health and idleness; reaps orphan replicas; counts launch failures; computes `PilotDeployment.state` |
| Inflight observer | Observer | Backstop that repairs orphaned admission entries in Redis (should be a no-op) |
| Pilot job controller | Controller | Submits pending jobs under cluster caps; tears down idle, unhealthy, terminal, or deleted jobs |
| Replica reconciler | Controller | Sole inserter of replicas and sole writer of `scheduled_deletion_at`; drives the live count to `desired_replicas` |
| Replica placer | Controller | Pure Postgres bin-packing of pending replicas onto pilot jobs |
| Replica launcher | Controller | Starts placed replicas on running pilots |
| Replica drainer | Controller | Stops replicas marked for deletion and frees their GPUs |
| Autoscaler | Controller (per Model) | Sole writer of `desired_replicas` |
| Retention sweeper | Worker | Hard-deletes expired soft-deleted rows |
| Health alerter | Worker | Debounced Slack alerts (see the [Admin's Guide](admin-guide.md#health-alerts)) |

### Pilot jobs

The pilot job controller submits a `pending_submit` job only while the cluster
is under `max_concurrent_jobs` and `max_num_nodes`, the cluster has not latched
on start failures, and the job is within `max_nodes_per_job`. It retires a job
when it has been idle past `pilot_max_idle_time_min`, unreachable past
`pilot_max_unhealthy_time_min`, has reached a terminal state, or is marked for
deletion. Retirement asks the scheduler to delete the job without force. The
job stays `exiting` until the scheduler stops reporting it, because a deletion
acknowledgement is not proof the allocation was released.

The observer owns the job-name prefix. A scheduler job carrying that prefix but
with no matching row is an orphan, and the observer terminates it directly.

### Replicas

The **reconciler** first drains replicas that can no longer serve: those in a
terminal state, or whose pilot job is dying. It then compares the live count to
`desired_replicas`. When short, it inserts rows. Before inserting, it locks the
deployment row (`SELECT … FOR UPDATE`) and recomputes the deficit, so concurrent
passes cannot both fill the same gap. When over, it drains in priority order
`pending > placed > unhealthy > launching > ready`, oldest first.

The **placer** sorts pending replicas by `created_at − 5 min × gpus_per_node`.
This gives large replicas a head start for packing efficiency without starving
small ones. Placement rules:

- A multi-node replica gets a dedicated, empty pilot job.
- A single-node replica goes on the node with the fewest free GPUs that still
  fits (best fit). GPUs need not be contiguous, though the lowest indices are
  preferred.
- Replicas can be placed on pending jobs before they start running.
- If nothing fits and the cluster has headroom, the placer creates a new job
  sized to the replica. Otherwise the replica stays pending with `AT_CAPACITY`.

`PilotJob.assign_replica()` re-reads the job `FOR UPDATE` to check invariants
before committing.

The **launcher** treats a 409 from the pilot as a retry of a launch that already
succeeded, and verifies it with `/status`. A `ReplicaStartError` marks the
replica `error` and counts against the deployment. Network errors raise, so the
reconcile backs off without penalizing the deployment. If a launch succeeded
but its response was lost, the replica observer later reaps the unregistered
replica.

The **drainer** waits before stopping a `ready` replica: at least 20 s (for the
router config to drop it), then until it has no in-flight requests or 300 s have
passed. It calls `stop-replica` even for terminal replicas, because the pilot
holds their GPUs until told otherwise. It then frees the GPUs in the database
and sets `deleted_at`.

An applied spec change does not restart running replicas. They keep their
launch configuration, while pending ones pick up the new one. A zero-downtime
rollout is therefore: scale up, let the new replicas become ready, then scale
back down so the older replicas drain first.

### Autoscaler

The demand signal is per **Model**, and the policy is per **deployment**. The
autoscaler reconciles one model at a time, on a fixed 10 s clock with no early
wakeups, because the EWMA assumes regular samples.

1. Sample the model's total in-flight requests and its monotonic capacity-reject
   counter from Redis.
2. Compute the reject rate over `reject_window_sec`, clamping negative deltas
   that a Redis flush would cause.
3. Compute `demand = inflight + reject_rate × avg_request_duration_sec` and fold
   it into an EWMA (`ewma_alpha`). The second term is the slots the rejected
   traffic would have occupied.
4. For each child deployment:
   - If the launch-failure budget is exceeded, set `desired_replicas = 0`.
   - If there is no `scaling_strategy`, leave the deployment alone (manual
     scaling).
   - **Cold start:** if at zero replicas with `immediate_cold_start`, and a
     capacity reject happened recently, scale to at least 1 immediately.
   - Otherwise, look up the target on the `scaling_thresholds` ladder of
     `(demand_lower_bound, replicas)` rungs, clamped to
     `[min_replicas, max_replicas]`.
   - Scale **up** immediately. Scale **down** only after the lower target has
     held for `scale_down_sustain_sec`. Each candidate target carries its own
     start time, and a rise in demand clears it.

Because deployments share one signal but have their own ladders, equal ladders
make deployments scale together, while a higher ladder on deployment B makes it
spill over only after A has topped out. Autoscaler state (EWMA, reject window,
scale-down candidates) is one JSON blob per model in Redis
(`rt:model:{model}:autoscaler`).

---

## 8. The pilot system

A pilot is one scheduler job holding GPU nodes. Getting it running is the
scheduler adapter's only job. After that, the gateway talks to the pilot
directly over mTLS, so starting a replica is a sub-second HTTP call. A scheduler
or Globus Compute outage only prevents new pilots; running models stay
reachable.

### Submission

![Pilot submission through a scheduler adapter](images/Diagrams-Control-Plane-qsub.drawio.svg)

`SchedulerAdapter` (`first_common/schema/base_scheduler.py`) is a small
interface: submit, poll statuses, terminate, and stage or read files.
`PilotSubmitter` (`services/pilot_submitter.py`) sits above it. For each job it
builds `PILOT_*` environment overrides (job name, port, allowlist, workdir,
node and GPU counts, walltime, node admission) layered on the cluster's
pre-staged `PilotRuntimeConfig`. It renders a submit script that runs the
cluster's preamble and then `exec`s the pinned `first-pilot`, so the pilot
inherits the batch shell's PID and receives scheduler signals directly. Finally
it submits under the cluster's job-name prefix.

| Adapter | How it reaches the scheduler | Endpoint discovery |
|---|---|---|
| `GlobusComputePBSAdapter` | Registers `qsub`/`qstat`/`qdel`/file helpers as Globus Compute functions and polls their results | The pilot's ready file in the shared workdir |
| GraphQL PBS adapter | The site's GraphQL scheduler API; the script is sent inline | Allocated machines' HSN addresses from live scheduler state |

GraphQL's `allocatedMachines` does not say which machine is the job's head
node. The observer therefore probes every allocated machine's first HSN address
concurrently, and whichever answers `/status` over mTLS becomes `manager_url`.
mTLS proves the peer is a pilot of this cluster, and exclusive allocation means
it is this job's pilot. The adapter translates a small, validated subset of
`scheduler_flags` into GraphQL placement resources (`place=scatter:excl…:group=`,
`select=…:host=…`). It rejects anything else before submission and never
passes flags through to a shell. Static per-task resources come from
`pilot_system.scheduler_config.task_resources`.

### On the node

![Pilot on-node architecture](images/Diagrams-Pilot-Architecture.drawio.svg)

The pilot starts NGINX first and puts everything behind it. NGINX is the only
listener on the node's single external port. The control API and every replica
listen on loopback or Unix sockets.

```text
gateway ──mTLS──▶ NGINX :external_port
                    ├── /control/           → pilot control API
                    ├── /replicas/{name}/   → that replica's socket
                    └── /node-metrics/...   → optional node exporter
```

NGINX enforces the IP allowlist and the client certificate. It then
**authorizes by certificate subject**, mapping `$ssl_client_s_dn` to a role and
denying everything else:

| Client CN | Held by | Allowed |
|---|---|---|
| `first-control` | controller manager | Control and replica paths |
| `first-router` | API server | `/replicas/…`; `GET /control/logs/…` |
| `first-metrics` | Prometheus | `GET …/metrics` only |

The pilot presents `CN=first-pilot` with SAN `<cluster>.first-pilot.internal`.
Clients dial by IP but verify that cluster name, so one cluster's certificate
is rejected by clients of another. No gateway process holds a CA key;
certificates are issued offline (see the
[Admin's Guide](admin-guide.md#certificates)). A pilot refuses to start if its
certificate would expire within its walltime. NGINX reloads gracefully as
replicas come and go, without dropping in-flight streams.
`proxy_ignore_client_abort off` is load-bearing: when the gateway aborts,
NGINX closes the upstream, vLLM aborts, and the GPU is freed.
`proxy_next_upstream off` ensures NGINX never replays an inference POST.

The control API:

| Endpoint | Purpose |
|---|---|
| `POST /start-replica` | Start a replica from a `ResolvedLaunchSpec` on specific GPUs; rejects local conflicts |
| `POST /stop-replica/{name}` | Stop it, free its GPUs, drop its route |
| `GET /status` | Replicas and the node/GPU inventory |
| `GET /logs/{name}` | Tail of the replica's stdout, stderr, and log file |

The **replica manager** discovers GPUs (`nvidia-smi` over SSH or one PALS rank
per host) and tracks `(host, gpu)` claims under a lock. Resource bookkeeping is
mirrored: the gateway's placer avoids conflicts, and the pilot rejects any
that slip through. Each **replica** is a process group with a health-check
thread. It moves `launching → ready` on its first healthy check, or to
`start_timeout` after `max_startup_sec`. It moves `ready → unhealthy` after
repeated failures and back on success, and to `error` on a nonzero exit.
Stopping runs the pre-stop script, then SIGTERM, then SIGKILL, then the
post-stop script.

Launch templates are Jinja2 rendered with a strict context: `parameters.*`,
`runtime.*` (replica name, served model name, Unix socket, node and GPU
counts, env, the model's `max_model_len`), and a `quote` filter (`shlex.quote`).
Pilot deployments must serve metrics at a path ending in `/metrics`, because
that is all the metrics role may reach.

### Node admission

Before serving, a pilot can screen every node in its allocation
(`pilot_system.node_admission`). Checks live in `first_pilot/node_checks.py`.
Each is a pure function from one node's `GpuInfo` list to faults keyed by GPU
index, registered by name in `CHECKS`. All nodes are sampled at once, and a
fault counts only if a second sample repeats it. An exception or sampling
failure fails the start but blames no node. Add a check to `IDLE_CHECKS` if it
only makes sense on idle GPUs. To check a new `nvidia-smi` field, add it to
`gpu_inventory.QUERY_FIELDS` and `GpuInfo`. `tcp_self_connect` is a GPU-free
network check run on each node. On a confirmed fault, the pilot takes the
configured action (`exit` or `pbs_quarantine`) and exits, and the gateway sees
an ordinary failed pilot. Operations are covered in the
[Admin's Guide](admin-guide.md#node-admission-and-quarantine).

### Node monitoring

`pilot_system.node_monitor` (off by default) pins a site exporter executable by
path and SHA-256, a network interface, and a job-private port. Once the pilot
is ready, it starts one exporter per allocated node, passing `--interface`,
`--port`, `--head-ip`, and `--token-file`. The exporter must bind only that
interface, accept only the head node's address, and require the
`X-First-Node-Monitor-Token` header from the token file. Prometheus scrapes
`/node-metrics/<incarnation>/<rank>/metrics` on the head's NGINX with the
metrics certificate, and NGINX forwards to that node's exporter. The
incarnation keeps a stale target from scraping a later allocation on the same
address. A failed exporter stays discoverable, so it shows as `up=0`, and it
never affects model traffic.

### Audit trail

Files under the pilot's persistent `workdir/audit/` outlive the allocation:

- a JSON line for every `/control/` request, including the mTLS subject and
  denied requests;
- a JSON access log for all traffic, without paths or bodies.

Each replica's rendered scripts stay in `workdir/replicas/<name>/`. Joined with
`ConfigVersion.applied_by`, these attribute any replica start to its caller and
its exact script.

---

## 9. Structured logging

The API server emits three structured events, correlated by `request_id`:

| Event | Emitted | Carries |
|---|---|---|
| `RequestLog` | After auth | User and auth context, method, path, client address |
| `InferenceLog` | Once per backend attempt | Model, deployment, cluster, backend, `outcome`, `attempt`, token usage, timings |
| `ResponseLog` | After the response is sent | Status, duration, streaming flag, plus a summary of the request and its final attempt |

The split is deliberate:

- **Failures are the valuable rows.** A single end-of-request event never runs
  when a worker crashes mid-stream, but the `RequestLog` was already written.
- **Write grain differs from read grain.** A request can have several attempts.
  The `ResponseLog` summary gives analytics one row per request, while
  `InferenceLog` keeps every attempt.
- **Loss becomes detectable.** A successful response with no `InferenceLog` is
  a countable missing row.

Every event also has a unique `event_id`. Deduplicate on `event_id`, the
identity of the write, and correlate on `request_id`, the identity of the
request; they must never be the same column. Events go to stdout through a
bounded, non-blocking `QueueHandler`, so logging never applies backpressure to
inference. Bodies of 2,000 bytes or more are written to files off the request
path. Shipping these to S3 and ClickHouse is an operations concern; see
[Log shipping](admin-guide.md#log-shipping) and FIRST-analytics.

---

## 10. Design rationale

**HTTP passthrough.** The gateway is a faithful proxy for API surfaces it does
not own: OpenAI Chat Completions and Responses, and Anthropic Messages. vLLM
and similar engines already implement them over HTTP and SSE. Relaying bytes
means the gateway never maintains a codec that churns with every upstream
change to tool calls, reasoning deltas, or usage. HTTP also already solves
streaming, backpressure, and disconnect propagation, which matters because a
disconnect must free the GPU.

**mTLS through NGINX, not a custom transport.** gRPC would need transcoding on
both ends, since engines don't speak our protobuf. Its HTTP/2 head-of-line
blocking is worse for many parallel token streams. ZeroMQ would mean building
correlation, streaming, auth, and observability from scratch, to save
milliseconds against seconds of generation. TLS 1.3 with client certificates
from a private CA is something security teams already know how to audit, and
`curl --cert` reproduces any request from a login node. If fan-out ever demands
multiplexing, the next step is HTTP/2, still behind NGINX.

**The gateway initiates every connection.** One direction means one firewall
rule, per-backend pools sized to concurrency, and no outbound credentials on
batch jobs. The cost is that the gateway must be able to route to compute
nodes, which is load-bearing for the whole design. Status is polled. If push
is ever needed, it would be a webhook over the same mTLS.

**Declarative configuration.** The whole catalog is version-controlled YAML
(the `gateway-api-fixtures` repo). A fresh gateway plus the manifests
reproduces production. Single-writer fields and level-triggered controllers
make every step crash-safe.

**Redis for live state, Postgres for truth.** Admission needs atomic,
high-frequency counters across workers. The data plane depends only on Redis
and its in-memory snapshot. Everything in Redis is either rebuilt by the
control plane or expires on its own, so Redis is tuned for speed and is not
backed up.

**A general model platform, not an LLM proxy.** Nothing in the data plane
assumes an LLM. A non-LLM model needs only a deployment and, for a new
protocol, a passthrough route. SAM 3, DINOv3, and Triton RPC models are served
this way.

## 11. Future work

- **Kubernetes.** The Compose stack is a single-host step. The same image and
  settings are meant to move to a Kubernetes cluster.
- **Weight caching in the pilot.** A layered cache (origin → shared filesystem
  → node-local) with rsync-style verification, LRU eviction, and safe
  concurrent copies. Weights are currently staged by the site.
- **Batch inference.** Either keep batch as a separate client-side capability
  on users' own allocations, or add a `BatchJob` resource that reuses the
  `SchedulerAdapter` and data staging.
- **Usage accounting.** A capacity-based allocation unit and a rate card are
  proposed in [proposals/usage-accounting.md](proposals/usage-accounting.md).
- **Project attribution.** Usage events carry no project yet. One will be
  added once a request-time project signal exists.
