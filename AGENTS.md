# Dev Tools
- Use the Makefile shortcuts (mypy, format, lint/lint-fix, test, db-up/db-down, compose-up/compose-down)
- Verify changes with make mypy/format/lint/test
- Prod is deployed: every schema change is a new Alembic revision. Never edit an existing revision (including the initial schema).
- Change the models in `first_gateway/database/models.py`, then `make db-up` and `make migration m="short description"` to autogenerate a revision against a scratch database.
- After changing admin API schemas (e.g. `first_common/schema/resources/read.py`), run `make admin-sdk` to regenerate the admin console's typed client. It exports the schema from the app directly; no running stack is needed. See `packages/admin-console/CLAUDE.md`.

# Project layout
- This is a uv workspace
  - packages/common -> `first_common` is installed everywhere for shared schema and error types.
  - packages/gateway -> `first_gateway` is installed on the user-facing server only.
  - packages/pilot -> `first_pilot` is installed on HPC systems running Pilot Jobs.
  - packages/client -> `alcf_ai` is installed by end users for a Python SDK and CLI to access the gateway.
- Add tests under tests/ with common fixtures in tests/fixtures/

# Local Testing
- When creating a worktree, symlink the gitignored `.env` and `.env.secret*` files (`.env.secret` for host-run processes; `.env.secret.gateway`, `.env.secret.controller` for Compose) from the main checkout.
- The tests require a database running: use `make db-up` to bring up Redis and
Postgres correctly before `make test`.
- To run the gateway stack locally, use `make compose-up`. Then test it at http://localhost:8000.
- Point the CLI tool at your local stack to test end-to-end: `alcf-ai --base-url http://localhost:8000/api models ls` (admin operations use `first-admin`)
- Use `docker compose ps` and `docker compose logs <SERVICE> --since=1m` to view service logs
- Get an access token with `token=$(alcf-tokens get-token inference)`. If this fails, ask the user to refresh their login and try again.
