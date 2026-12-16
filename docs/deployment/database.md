# Database Migrations

Schema migrations live under
`packages/gateway/first_gateway/database/migrations/` and are managed by
[Alembic](https://alembic.sqlalchemy.org/).

Because the `alembic.ini` is inside the package tree (not at the repo
root), **every `alembic` invocation needs the `-c` flag**:

```bash
ALEMBIC=packages/gateway/first_gateway/database/alembic.ini

# Apply all pending migrations
uv run alembic -c $ALEMBIC upgrade head

# Show current revision
uv run alembic -c $ALEMBIC current

# Show migration history
uv run alembic -c $ALEMBIC history
```

## Creating a new migration

### Auto-generate from model changes

After editing `database/models.py`, generate a migration that diffs the
ORM metadata against the current database state:

```bash
uv run alembic -c $ALEMBIC revision --autogenerate -m "describe the change"
```

Always review the generated file — autogenerate doesn't catch everything
(e.g. triggers, functions, data migrations).

### Empty migration for hand-written SQL

```bash
uv run alembic -c $ALEMBIC revision -m "describe the change"
```

Edit the resulting file in `migrations/versions/` to add your `op.execute()`
calls.

## How it connects

`migrations/env.py` reads `FIRST_DB_URL` from the environment — the same
variable the application's `Settings` class uses. No additional
configuration is needed; the compose stack and the test fixtures both set
this variable. Migrations must run as the database owner, not as a service's
role (see below).

## Database roles

Each service connects as its own role, created by the `app database roles`
migration (`a46463248669`):

| Role | Used by | May |
|---|---|---|
| `first_gateway` (owner; `POSTGRES_USER`) | migrations, `make db-roles`, backups | everything |
| `first_controller` | `controller-manager` | read and write rows, use sequences; no DDL, no writes to `alembic_version` |
| `first_apiserver` | `inference-gateway` | `SELECT` only |

Default privileges give both roles the same rights on tables that later
migrations create, so a new table needs no grant of its own. A new service
that only reads can use `first_apiserver`'s grants as a model.

The migration creates the roles without a password: they cannot log in until
one is set. The password lives in the service's own `FIRST_DB_URL`
(`.env.secret.gateway`, `.env.secret.controller`), and `make db-roles` copies
both into Postgres (`python -m first_gateway.database.roles`, as the owner).
Run it once, and again after changing either password. In dev, the
`migration` service does this with the passwords in `compose.dev.yaml`.

The owner's URL is only in `.env.secret.migration`, which no service reads:
`make migrate`, `make db-roles` and `make prod-rollout` pass it to a one-off
container (`scripts/db-as-owner.sh`).

### Moving a running prod stack to the roles

1. Create `.env.secret.migration` from `.env.migration.example`, with the URL
   the services use today (the owner's).
2. `make prod-rollout`, and migrate when it asks. The roles now exist; the
   services still connect as the owner.
3. In `.env.secret.gateway` and `.env.secret.controller`, change `FIRST_DB_URL`
   to `first_apiserver` / `first_controller` with new random passwords
   (e.g. `openssl rand -hex 24`), then `make db-roles`.
4. Recreate `controller-manager` (`docker compose up -d --no-deps
   --force-recreate controller-manager`), and `make prod-rollout` again for the
   gateway replicas: both now read their new `FIRST_DB_URL`.

## Migrations in dev vs prod

The `migration` service in `deploy/compose.dev.yaml` runs
`alembic upgrade head` automatically on startup, after postgres is
healthy. The dev database lives in a named volume (`postgres-dev`) that
persists across restarts; use `make db-reset` to wipe it and re-apply the
full migration chain from empty.

In prod migrations are **manual** — there is no `migration` service in
`deploy/compose.prod.yaml`. `make prod-rollout` offers to run
them, from the new image, before it starts new replicas. `make migrate` does the
same by hand: `alembic upgrade head` in a one-off container. Both run as the
owner, from `.env.secret.migration`.

Some revisions must run *before* the new image starts serving. Revision
`a68035973f3a` backfills `max_nodes_per_job` into every stored
`cluster.pilot_system` (as that row's `max_num_nodes`, so behavior is
unchanged until the Cluster manifests are re-applied). The previous image
ignores the added key, but the new image cannot read a pilot cluster without
it: migrate from the new image before starting the services on it, as
`make prod-rollout` does. The revision also refuses to run, and changes nothing, if a stored
`ip_allowlist` would fail the new validation (a wildcard, or IPv4 wider than
`/24`); fix that Cluster with the previous version first.

## Test fixtures

The `template_db` pytest fixture (`tests/fixtures/db.py`) runs
`alembic upgrade head` to build the template database, so integration
tests get the exact same schema and triggers that production uses.
