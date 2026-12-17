# Appendix: FIRST v1 and the migration to v2

FIRST v2 replaced v1 in production in December 2026. This appendix collects
what is still useful to know about v1: why it was replaced, the compatibility
routes v2 still serves for v1 clients, and where v1's data went. Nothing here
is needed to run or use v2 day to day.

## Why v1 was replaced

v1 put [Globus Compute](https://www.globus.org/compute), a Function-as-a-Service
layer, directly in the inference path. Every request became a remote function
call:

```text
Gateway → Globus Compute (cloud) → endpoint on login node → Parsl → worker on compute node → vLLM
```

That got FIRST into production quickly on existing HPC infrastructure, but most
of v1's limits traced back to it:

- **Latency.** Every request made a cloud round trip and several login-node hops.
- **Streaming.** A function call returns one value, so v1 streamed tokens by
  having compute nodes POST chunks back to the gateway. That was tied to the
  Chat Completions format, needed inbound connectivity to the gateway, and
  loaded Redis heavily.
- **Reliability.** User-space manager processes on login nodes died under
  resource pressure, taking their models offline.
- **Coupling.** Function serialization required matching Python environments on
  the gateway and the endpoints.
- **Operations.** Endpoint code was a serialized closure registered under a
  UUID. A one-line change meant re-registering it and updating configuration on
  both sides, and much of the configuration lived in shell scripts in a service
  account's home directory.

v2 adopts one constraint instead: every model is reachable from the gateway
over HTTPS. The data plane became ordinary HTTP proxying, and Globus Compute
moved to an optional control-plane role, submitting pilot jobs. A Globus Compute
outage now prevents only new pilots; running models stay reachable. The root
README's *Improvements over v1* table summarizes the differences.

## Legacy v1 routes

v2 still serves v1's `/resource_server/...` routes, so unmodified v1 clients
keep working. The routes are deprecated and will be removed; new code should
use the `/api` routes in the [User's Guide](user-guide.md).

| v1 route | Behavior in v2 | v2 equivalent |
|---|---|---|
| `POST /resource_server/{cluster}/{framework}/v1/{endpoint}` | Inference pinned to the model's deployment on `{cluster}`. `{framework}` is ignored. | `POST /api/deployments/{slug}/v1/{endpoint}`, or `/api/federated/v1/{endpoint}` to let the gateway choose |
| `GET /resource_server/list-endpoints` | Visible models grouped by cluster | `GET /api/catalog/v1/models` |
| `GET /resource_server/{cluster}/models` | Visible models with a deployment on the cluster | `GET /api/catalog/v1/deployments/pilot` and `/deployments/static` |
| `GET /resource_server/{cluster}/jobs` | Deployment states mapped onto v1's running, queued, and stopped groups (approximate) | `GET /api/catalog/v1/deployments/pilot` |
| `GET /resource_server/status` | Each cluster: `true` unless under maintenance (no auth) | `GET /api/catalog/v1/clusters` |
| `GET /resource_server/whoami` | The caller's identity | `GET /api/whoami` |
| `PUT /resource_server/data/staging` | Create the caller's staging area | `PUT /api/data/v1/staging` |
| `GET /resource_server/health` | Liveness | `GET /api/health` |

When a model was retired from the requested cluster, the inference route
returns 410 `deployment_retired`, listing the clusters where the model still
runs (or the declared replacement) with their v1 base paths. The code is
`packages/gateway/first_gateway/apiserver/routes/v1_compat.py`.

## Authentication settings

v2 enforces the same global identity gates as v1. When the configuration was
carried over, the v1 settings mapped to v2 as follows:

| v1 `.env` | v2 environment |
|---|---|
| `AUTHORIZED_IDP_DOMAINS` | `FIRST_GLOBUS__AUTHORIZED_IDP_DOMAINS` |
| `AUTHORIZED_GROUPS_PER_IDP` | `FIRST_GLOBUS__AUTHORIZED_GROUPS_PER_IDP` |
| `AUTHORIZED_GLOBUS_SERVICE_USERNAMES` | `FIRST_GLOBUS__AUTHORIZED_SERVICE_USERNAMES` |

v1 used whitespace- or semicolon-separated text lists, and its per-IdP map held
comma-separated group strings; v2 uses JSON lists and a JSON map of lists.
`scripts/check-auth-parity.py` compares a v1 `.env` with a rendered v2 Compose
configuration without printing any values.

## v1 data

- **Logs and bodies in S3.** v1's shipping was removed after its last files
  were uploaded. What it wrote stays in the same buckets:

  ```text
  v1/raw/vector-logs/YYYY/MM/DD/<time>-<uuid>.jsonl.gz
  v1/raw/large-requests/<request_id>.json
  v1/raw/logs/out.log.<date>                (whole daily files, before Vector)
  ```

- **ClickHouse.** v1 usage was backfilled into the same tables as v2. v1 lines
  carry no event ID, so their rows are keyed on the SHA-256 of the line.
  FIRST-analytics documents the unified v1/v2 views and the backfill
  (`docs/appendix-2026-12-migration.md` there).
- **Model catalog.** `gateway-api-fixtures` keeps the legacy v1 database fixtures
  alongside the v2 manifests, and its README describes how a v1 endpoint was
  retired.

## v1 documentation

v1's code is on the archived `v1` branch, and its documentation is at
[argonne-lcf.github.io/FIRST](https://argonne-lcf.github.io/FIRST/).
