# Developer Guide

## Prerequisites

You will need the following installed:

- uv
- Docker / Compose
- libpq / psql
- NGINX (for running pilot integration tests)

## Setup

### Install the uv workspace

```bash
# Installs all dependencies and pre-commit git hooks:
make install-dev

# Shortcut for:
uv sync --all-groups
pre-commit install
```

### Configure .env files

`.env` is loaded by `alcf-ai` and Docker Compose and should contain:

```ini
# For convenience (don't need to repeat -f flag to docker compose every time):
COMPOSE_FILE=deploy/compose.yaml:deploy/compose.dev.yaml
COMPOSE_PROJECT_NAME=first

# For convenience when using alcf-ai client against local docker compose stack:
# (could also just specify --base-url)
inference_base_url=http://localhost:8000/api
```

Secrets live in `.gitignore`d files, scoped per process so that the
internet-facing gateway never holds a credential that can submit work to a
cluster (see [Environment files](../deployment/docker.md#environment-files)):

- `.env.secret.gateway` and `.env.secret.controller` — what the Compose
  `inference-gateway` and `controller-manager` services read. Copy them from
  `.env.gateway.example` and `.env.controller.example`. Cluster credentials
  (`FIRST_GLOBUS__COMPUTE_CLIENT_*`, `FIRST_KEYCLOAK_CLIENTS`) go only in the
  controller file: the gateway refuses to start with them.
- `.env.secret` — for processes run on the host (a host-run controller,
  `first-admin`, scripts). At a minimum:

```ini
FIRST_GLOBUS__APP_ID="globus auth app id" # use same as previous
FIRST_GLOBUS__APP_SECRET="globus auth app secret"
```

### Generate dev certificates

The gateway talks to pilots over mTLS and loads its certificates from files,
not env vars. Generate a throwaway dev CA and the standard certificate set into
the `.gitignore`d `pki/` directory:

```bash
make pki
```

Compose mounts these into each service as Docker secrets
(`/run/secrets/pilot_ca.crt`, `pilot_client.crt`, `pilot_client.key`), each
service getting its own identity. When running the gateway outside Compose,
point `FIRST_PILOT_CA_CRT_FILE`, `FIRST_PILOT_CLIENT_CRT_FILE` and
`FIRST_PILOT_CLIENT_KEY_FILE` at files in `pki/` (`.env.local` already does,
with the `first-control` identity). Tests generate their own throwaway CA. See the
[Certificate Manager](../packages/certmanager.md) for details.

### Start local services and test
Bring everything up in the Dev Docker Compose stack with:

```bash
make compose-up
```

Run all code quality checks locally:

```
make format
make lint-fix
make mypy
make test
```

Run a declarative apply against the local service:

```bash
alcf-tokens login
first-admin apply tests/resource_specs/baseline/
first-admin audit
```

## More on the Docker Compose setup

- Docker Compose supports combining YAML files. A single **base** file
  (`deploy/compose.yaml`) holds the services common to every environment; thin
  **overlays** add the differences: `deploy/compose.dev.yaml` for dev,
  `deploy/compose.prod.yaml` for prod, and an opt-in `deploy/compose.tunnel.yaml`
  for the SOCKS tunnel.
- The Dev stack runs a `migration` service that applies `alembic upgrade head` on
  startup, after postgres is healthy. Dev data lives in a named volume
  (`postgres-dev`) that persists across restarts; use `make db-reset` to wipe it
  and re-apply the full migration chain.
- Prod uses **external** data volumes (so `docker compose down -v` can't delete
  them) and does **not** auto-migrate — see the
  [Docker Deployment](../deployment/docker.md) guide for the full dev-vs-prod story.

## Env File Structure

Environment variables are layered into the Compose containers. The base file loads
only what's valid everywhere; each overlay adds its own file, so no dev value can
leak into prod:

1. `.env.default` — common, non-secret variables (base).
2. `.env.secret.gateway` / `.env.secret.controller` — each service's own
   secrets (base). `postgres` gets only its `POSTGRES_*` settings.
3. `.env.compose` — **dev only**: variables specific to services inside compose,
   mostly the network (the redis/postgres hostnames are `redis`/`postgres`, not
   `localhost`) and dev DB credentials.
4. `.env.prod` — **prod only**: non-secret prod DB name and service URLs.

When running tests on the local host, we want to reuse the postgres/redis services
running in the containers. However, they bind to ports on `localhost` and the
hostnames in `.env.compose` do not exist outside the Compose network.

Therefore a `.env.local` file sets the service endpoints to `localhost:5433` for
postgres and `localhost:6380` for redis. The `.env.local` file is never seen inside
the Docker Compose stack, but it makes local testing convenient by reusing the
compose services.

## Settings loading

The `Settings` class uses Pydantic `BaseSettings` to load and validate all settings at startup.  The settings can come directly from environment variables, which take precedence, or be loaded from the list configured in `env_file` for local development convenience.

Docker Compose works by the former path: Compose `env_files` sets environment variables for each container, and the `Settings` class parses the environment variables without seeing any `.env.*` files.  This is why the .compose.yaml file is never mentioned in the `Settings` class.

Local development uses the `env_file` configured on the Settings class instead.  It discovers and layers the variables in the `.env.default`, `.env.local`, and `.env.secret` files.

The gateway (apiserver) is the exception: it layers `.env.secret.gateway` in
place of `.env.secret` (`GATEWAY_ENV_FILES` in `apiserver/api.py`), because the
shared host file also holds the controller's cluster credentials and the
gateway refuses to start with those. The test suite does not depend on either
file: its `client` fixture gives the gateway dummy Globus app settings.

Environment variables use the `first_` env prefix and `__` nested delimiter.  So `settings.db_url` is loaded from `FIRST_DB_URL` and `settings.globus.app_id` comes from `FIRST_GLOBUS__APP_ID`.

## Testing the LiteLLM Router against a live cluster

Useful when you need to drive a real cluster's backends from a laptop —
e.g., reproducing a router bug against the actual Sophia replicas. Open a
SOCKSv5 proxy through the login node and point the gateway through it:

```bash
# Create a SOCKSv5 proxy on localhost:8080 that tunnels through sophia
ssh -D 8080 -o "ControlMaster=no" sophia

# In the shell where the gateway (or a one-off Router) will run:
export ALL_PROXY=socks5://localhost:8080

# The aiohttp transport is the default for prod, but it doesn't honor
# ALL_PROXY. Disable it in DEV ONLY to fall back to plain httpx, which
# does:
export DISABLE_AIOHTTP_TRANSPORT=True
```

The router has to be run with the `httpx[socks]` extra:

```bash
uv run --with litellm,httpx[socks] python
```

You can now hit backend nodes by IP — internal DNS will not resolve from
the laptop:

```bash
curl http://10.140.49.238:8000/v1/chat/completions
```

And the router works end-to-end against the real backend:

```python
from litellm import Router

router = Router(
    model_list=[
        {
            "model_name": "gemma-4",
            "litellm_params": {
                "model": "hosted_vllm/google/gemma-4-E4B-it",
                "api_base": "http://10.140.49.238:8000/v1",
                "api_key": "dummy",
            },
        }
    ],
)
```