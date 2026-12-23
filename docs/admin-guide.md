# Admin's Guide

This guide covers running FIRST in production: installing the gateway stack,
releasing new versions, managing the model catalog, certificates, monitoring,
and troubleshooting. It assumes you know the concepts in the
[root README](https://github.com/argonne-lcf/FIRST/blob/main/README.md).
How the code works is covered in the [Developer's Guide](developer-guide.md),
and how clients use the service in the [User's Guide](user-guide.md).

A FIRST deployment spans three repositories:

| Repository | Holds |
|---|---|
| `inference-gateway` (this one) | The gateway, controller manager, pilot, Compose stack, and host configuration |
| `gateway-api-fixtures` | The model catalog: the Dev and Prod manifests (`firstv2-manifests/`), launch configurations, and per-model runbooks |
| `FIRST-analytics` | ClickHouse and Grafana on the analytics VM: usage tables, dashboards, and their security model |

## Contents

1. [The gateway stack](#the-gateway-stack)
2. [Installing a production host](#installing-a-production-host)
3. [Releases and maintenance](#releases-and-maintenance)
4. [Managing the catalog](#managing-the-catalog)
5. [Certificates](#certificates)
6. [Node admission and quarantine](#node-admission-and-quarantine)
7. [Monitoring](#monitoring)
8. [When things go wrong](#when-things-go-wrong)
9. [Site notes](#site-notes)

### Common tasks

| I want to... | Do this |
|---|---|
| Release new gateway code | [`make prod-rollout`](#rolling-out-the-gateway) |
| Restart the controller manager | `docker compose restart controller-manager` (safe at any time) |
| Add or change a model | [`first-admin plan` / `apply`](#plan-and-apply) |
| Scale a deployment by hand | `first-admin set-desired-replicas <deployment> <n>` |
| Take a cluster out for maintenance | Set its [`maintenance_notice`](#a-cluster-is-down-or-going-into-maintenance) and apply |
| Take the whole service down | [`touch /var/www/maintenance_on`](#taking-the-whole-service-down) on the host |
| Find out why users get errors | [`gateway_error_miner.py`](#triage-errors-with-the-error-miner) |
| Release a quarantined node | `qdel` its `first_quar_*` job ([details](#node-admission-and-quarantine)) |
| Retry a failed deployment or cluster now | `first-admin reconcile-reset <Kind>.<name>` |
| Renew certificates | [Certificates](#certificates) |

---

## The gateway stack

The gateway runs as a Docker Compose application on one VM. A base file
defines the services common to every environment, and overlays add the
differences. The base file never runs alone.

```mermaid
flowchart TB
    Client([client / alcf-ai])
    subgraph host[Gateway VM]
      NX["host nginx :443"]
      subgraph net["Compose network"]
        API["inference-gateway<br/>4 replicas"]
        CM["controller-manager<br/>127.0.0.1:9100"]
        PG[("postgres")]
        RD[("redis")]
        PROM["prometheus<br/>127.0.0.1:9090"]
        APX["prometheus-analytics-proxy<br/>read-only"]
        VEC["vector, prompt-shipper"]
      end
    end
    Pilot([HPC pilots and static backends])
    OLAP["Analytics VM<br/>ClickHouse, Grafana"]

    Client --> NX --> API
    API --> PG & RD
    CM --> PG & RD
    API --> Pilot
    CM --> Pilot
    PROM -->|scrape| CM & API & Pilot
    OLAP -->|"HTTPS :9090"| APX --> PROM
    NX -->|"/dashboard/"| OLAP
    VEC --> OLAP
```

| Service | Role |
|---|---|
| `inference-gateway` | The user-facing API. Four replicas, each one uvicorn process. In prod each replica is published on its own loopback port and the host nginx balances across them. |
| `controller-manager` | Every controller, the health alerter, and the **admin API and console** on `127.0.0.1:9100`. Same image as the gateway. |
| `postgres` | The catalog and controller state. Published on `127.0.0.1:5433`. Backed up nightly. |
| `redis` | Router config, admission counters, token cache, autoscaler state. Reached over a Unix socket; in prod it is unreachable from any other container or host account (use `make redis-shell`). Expendable and not backed up. |
| `prometheus` | Scrapes the gateway, the controller manager, and every backend. Keeps about 15 days (5 GB). Loopback only, TLS 1.3. |
| `prometheus-analytics-proxy` | The only non-loopback way into Prometheus: the read-only query API, for the analytics Grafana. |
| `vector`, `prompt-shipper` | Ship structured logs and large bodies off the VM (`log-shipping` profile). See [Log shipping](#log-shipping). |

The files in `deploy/`:

| File | Purpose |
|---|---|
| `compose.yaml` | Base services |
| `compose.prod.yaml` | Prod overlay: loopback-published replicas, external data volumes, `.env.prod`. No nginx container and no automatic migrations. |
| `compose.dev.yaml` | Dev overlay: an nginx container on `:8000`, automatic migrations, dev volumes, `.env.compose` |
| `compose.analytics.yaml` | The Prometheus analytics proxy (prod, and the dev VM through `compose.dev-analytics.yaml`) |
| `compose.tunnel.yaml` | Dev only: a SOCKS tunnel for laptops with no route to the clusters |
| `Dockerfile` | One image for the gateway and the controller manager |
| `nginx.prod.conf.example`, `host/nginx.conf` | The prod host's nginx site and global configuration |
| `first.service.example` | systemd unit for the prod stack |
| `prometheus.yml`, `prometheus-scrape.d/` | Scrape configuration |
| `proxy-tier/` | Edge nginx VMs: Ansible playbooks for the exporters and log rotation, the access log metrics program, and the reviewed copy of the site file that CELS Ansible installs |
| `log-shipping/` | Vector configuration and the prompt-shipper script |

**The admin surface is never public.** The admin API (`/control/v1`, the full
`/catalog/v1`), the admin console (`/admin-console/`), and its OpenAPI docs
(`/docs`) are served only by the controller manager on `127.0.0.1:9100`.
Operators reach them on the host or through a tunnel
(`ssh -L 9100:localhost:9100 <gateway-host>`). Never add an nginx
`proxy_pass` to that port. Admin requests require membership in the
`admin_group`.

## Installing a production host

### Files the stack mounts

These host paths must exist before `docker compose up`:

- **`pki/`**: the internal PKI, mounted as Docker secrets. It holds `ca.crt`,
  one client pair per service (`first-router`, `first-control`,
  `first-metrics`), and Prometheus's HTTPS pair (`first-prometheus`). See
  [Certificates](#certificates). The CA key is never deployed.
- **`pki/upstream/<set>/`**: `ca.crt`, `client.crt`, and `client.key` for each
  static backend that requires mutual TLS, typically one set per cluster. The
  directory is mounted read-only at `/run/secrets/upstream/` in the gateway,
  controller, and Prometheus, so adding a set needs no Compose change. After
  rotating a set, restart `inference-gateway` and `controller-manager`.
- **`pki/keycloak/<name>`**: one Keycloak impersonation client secret per
  file, mounted into the controller only. Reference each from
  `FIRST_KEYCLOAK_CLIENTS` as `file:///run/secrets/keycloak/<name>`, so the
  secret never appears in the container environment.
- **`pki/log-shipping/`**: the S3 and ClickHouse CA certificates
  (world-readable).
- **`packages/admin-console/dist`**: the built admin console
  (`npm run build` in `packages/admin-console`). Restart the controller after
  the first build.

On Linux, bind-mounted secrets keep their host owner and mode, so each key must
be owned by the container user that reads it:

```bash
sudo chown 900 pki/first-router.key pki/first-control.key          # app user
sudo chown 65534 pki/first-metrics.key pki/first-prometheus.key    # prometheus
sudo chown -R 900:900 pki/upstream pki/keycloak
sudo chmod 0750 pki/upstream pki/upstream/*
sudo chmod 0640 pki/upstream/*/client.key
sudo chmod 0400 pki/keycloak/*
```

### Environment files

Containers get their settings from `env_file` entries:

1. `.env.default`: non-secret defaults, checked in.
2. The service's own secret file (below).
3. `.env.prod` (prod overlay) or `.env.compose` (dev overlay).

Settings use the `FIRST_` prefix and `__` for nesting, for example
`FIRST_GLOBUS__APP_ID`. `.env` at the repo root (gitignored) selects the stack
with `COMPOSE_FILE`, `COMPOSE_PROFILES`, and `COMPOSE_PROJECT_NAME`; copy prod's
values from `PROD_COMPOSE` in the Makefile.

#### Secrets are scoped per service

Each service reads only the secrets it needs. Above all, the internet-facing
gateway holds **no credential that can submit work to a cluster**. A
compromised gateway yields only data-plane access: the `first-router` pilot
identity, static backend API keys, token introspection, and a read-only
database role.

| Secret file | Copy from | Read by | Holds |
|---|---|---|---|
| `.env.secret.gateway` | `.env.gateway.example` | `inference-gateway` | Globus resource-server app, data-staging client, static backend API keys, `FIRST_DB_URL` as `first_apiserver` |
| `.env.secret.controller` | `.env.controller.example` | `controller-manager` | Globus app, Globus Compute client, Keycloak clients, Slack token, static backend API keys, `FIRST_DB_URL` as `first_controller` |
| `.env.secret.postgres` | `.env.postgres.example` | `postgres` | `POSTGRES_PASSWORD` |
| `.env.secret.migration` | `.env.migration.example` | `make migrate`, `make db-roles`, `make prod-rollout` | The owner's `FIRST_DB_URL` |
| `.env.secret.log-shipping` | `.env.log-shipping.example` | `vector`, `prompt-shipper` | S3 key pair, ClickHouse password |

The gateway fails closed: it refuses to start if it is given
`FIRST_GLOBUS__COMPUTE_CLIENT_SECRET` or any `FIRST_KEYCLOAK_CLIENTS` entry. One
consequence is that the gateway can tail a **live** replica's log through its
pilot, but a finished replica's log stays on the cluster (the API answers 409
with its path), because reading it would need a scheduler credential.

Static backend API keys are referenced from manifests as
`env_var://FIRST_UPSTREAM_KEY_<NAME>`. Put the value in both the gateway and
controller secret files: the gateway uses it to proxy and the controller to
health-check.

The data-staging routes use their own Transfer-only Globus client
(`FIRST_DATA_STAGING_CLIENT_*` in the gateway's file). Without it they answer
503.

**Changing a setting** takes effect only when the container is recreated; a
restart keeps the old environment. Use `make prod-rollout` for the gateway and
`docker compose up -d --no-deps --force-recreate controller-manager` for the
controller.

#### Who may use the service

Every request passes the global identity gates before any per-model check.
They are set in both the gateway and controller environments:

| Setting | Meaning |
|---|---|
| `FIRST_GLOBUS__POLICIES` | Globus authentication policies the token must satisfy (JSON list; required) |
| `FIRST_GLOBUS__AUTHORIZED_IDP_DOMAINS` | Identity providers allowed at all (JSON list; required) |
| `FIRST_GLOBUS__AUTHORIZED_GROUPS_PER_IDP` | Per IdP domain, the Globus groups a user from that domain must belong to (JSON map of lists). Each key must also be an authorized domain. |
| `FIRST_GLOBUS__AUTHORIZED_SERVICE_USERNAMES` | Globus service identities (client apps) admitted without the domain gate |
| `FIRST_GLOBUS__ADMIN_GROUP` | Globus group whose members may use the admin API |

The gateway refuses to start with empty policies or domains, or with a
per-IdP key that is not an authorized domain. Fix the key or the domain list;
do not broaden access to make it start. Per-model access is configured in the
catalog through [access groups](#access-groups).

### Database roles

Each service connects as its own Postgres role:

| Role | Used by | May |
|---|---|---|
| `first_gateway` (owner) | Migrations, `make db-roles`, backups | Everything |
| `first_controller` | `controller-manager` | Read and write rows; no DDL |
| `first_apiserver` | `inference-gateway` | `SELECT` only |

Migrations create the roles without passwords. The passwords live in each
service's `FIRST_DB_URL`, and `make db-roles` copies them into Postgres. Run it
once, and again after changing either password. The owner's URL is only in
`.env.secret.migration`, which no long-running service reads.

**Rotating a role's password:** put a new one (`openssl rand -hex 24`) in that
service's `FIRST_DB_URL`, run `make db-roles`, then recreate the service
(`make prod-rollout` for the gateway, or `docker compose up -d --no-deps
--force-recreate controller-manager`). Between the two steps the old container
cannot open new connections, so do them back to back.

### First-time setup

```bash
# 1. Write the secret files above, and copy the certificates into pki/.
# 2. Create the external data volumes (docker compose down -v cannot remove them):
make prod-init
# 3. Select the prod stack in .env (COMPOSE_FILE, COMPOSE_PROFILES as in PROD_COMPOSE).
# 4. Start the databases, migrate, set role passwords, start everything:
docker compose up -d postgres redis
docker compose build
make migrate
make db-roles
docker compose up -d
# 5. Configure the host nginx and systemd unit (below), then the catalog.
```

### Host nginx

In prod the host's nginx terminates TLS and proxies to the replicas' loopback
ports. The site config sets SSE-friendly buffering, rate limits per client
address, and trusts `X-Forwarded-For` only from the front-end proxies: the
edge nginx tier, and the CELS proxies until that path is retired.

```bash
sudo cp deploy/host/nginx.conf /etc/nginx/nginx.conf
sudo cp deploy/nginx.prod.conf.example /etc/nginx/sites-available/first
# edit set_real_ip_from, server_name, and the TLS certificate paths
sudo ln -sfn ../sites-available/first /etc/nginx/sites-enabled/first
sudo rm -f /etc/nginx/sites-enabled/default
sudo nginx -t && sudo systemctl reload nginx
```

The site sends both `/api/` and the legacy `/resource_server/` paths to the
gateway replicas. It also proxies `/dashboard/` to the analytics Grafana with
verified upstream TLS (`proxy_ssl_verify` against the FIRST-analytics CA) and
strips `Authorization`, so only Grafana's own Globus login session
authenticates.

When auditing the host, never `apt remove` an nginx module package: `nginx-core`
depends on them. Set HSTS at the `server` level.

### Run on boot

`deploy/first.service.example` starts the stack after Docker on boot, and
stops it cleanly. It starts containers without recreating them, so a reboot
neither loses unshipped logs nor releases a new image. Migrations stay manual.

```bash
sudo cp deploy/first.service.example /etc/systemd/system/first.service
# edit WorkingDirectory and User
sudo systemctl daemon-reload && sudo systemctl enable --now first.service
```

---

## Releases and maintenance

### Rolling out the gateway

`make prod-rollout` releases the checked-out code, or a change to the gateway's
environment or Compose configuration, with no downtime and no lost logs:

1. Builds the image. If the database is behind, it offers to migrate (as the
   owner, from the new image).
2. Starts new replicas on the idle port block (`7001…` or `7101…`) and waits
   for each `/health`.
3. Points the host nginx at them and reloads it.
4. Waits up to 15 minutes (`DRAIN_TIMEOUT`) for the old replicas' requests to
   finish, then stops them.
5. Removes them once Vector has read their logs to the end.
6. Checks that `docker compose up` would now change nothing.

- **It failed before the nginx switch:** it removed the new replicas. Nothing
  changed for users.
- **It was interrupted, or Vector is behind:** run `make prod-rollout-finish`.
  It keeps the replicas nginx serves and retires the rest.
- **To roll back:** check out the previous commit and roll out again. Choose
  *skip* at the migration prompt.
- **To change the replica count:** edit `deploy.replicas` in
  `deploy/compose.yaml` and roll out. Old and new replicas overlap, so check
  that the VM has memory for both and that Postgres has connections (up to 15
  per replica, 100 in all by default).

Container numbers climb with each rollout (`-1..4`, then `-5..8`, ...). That is
harmless: find replicas by service, not by name.

!!! warning "Never run a bare `docker compose up -d` on a live prod stack"
    If the gateway's image or configuration changed, it recreates every replica
    at once. Requests are cut off, and log lines Vector has not read yet are
    deleted with the old containers. `docker compose down` and
    `make prod-down` delete them too.

Other services are released one at a time, with brief downtime for that
service only:

```bash
docker compose up -d --build --no-deps controller-manager
```

The controller manager is safe to restart at any time. Traffic keeps flowing
against the last published router config, and only fleet changes wait for it.

**One-time host setup for rollouts.** The rollout switches upstreams through a
root-owned helper:

```bash
# The server list, starting from the ports in use now:
for port in 7001 7002 7003 7004; do
  echo "server 127.0.0.1:$port max_fails=3 fail_timeout=5s;"
done | sudo tee /etc/nginx/first-gateway-servers.conf
# In the app_server upstream, replace the server lines with:
#   include /etc/nginx/first-gateway-servers.conf;

# Install the helper outside the checkout, after reading it:
sudo install -o root -g root -m 755 scripts/first-nginx-switch /usr/local/sbin/first-nginx-switch
# sudo visudo -f /etc/sudoers.d/first-rollout:
#   webportal ALL=(root) NOPASSWD: /usr/local/sbin/first-nginx-switch
```

Never point the sudo rule at the copy in the checkout, which the service user
can edit. Reinstall it when the script changes; `make prod-rollout` refuses to
run until the two match.

### Migrations

Prod migrations are manual: `make prod-rollout` offers them, or run
`make migrate`. Every migration must work with both the old and new code,
because old replicas keep serving during a rollout. Some revisions must run
before the new image starts serving. `prod-rollout` handles that ordering, so
prefer it to migrating by hand.

### Keeping images patched

Every image is pinned to a version tag and digest, so nothing changes,
including security fixes, until we change it. Three routines keep the stack
current:

- **Monthly, and when a scan shows a fixable HIGH or CRITICAL: rebuild without
  the cache.** The gateway image applies Debian updates in a cached layer.
  ```bash
  docker compose build --no-cache inference-gateway controller-manager
  make prod-rollout
  docker compose up -d --no-deps controller-manager
  ```
- **Monthly: refresh the pins.** For each `FROM` and `image:` in `deploy/` (and
  the service images in `.github/workflows/ci.yml`), take the newest version
  tag pushed more than 48 hours ago and pin its digest
  (`docker buildx imagetools inspect postgres:18.7 --format '{{.Manifest.Digest}}'`).
  Read the release notes for minor bumps, run `make test`, and recreate each
  changed service with `docker compose up -d --no-deps <service>`.
- **After every build, and weekly: scan.** New CVEs appear against unchanged
  images. Run Trivy from its own pinned image (bump its pin with the others):
  ```bash
  mkdir -p ~/.cache/trivy-scan
  for image in $(docker compose config --images | sort -u); do
    docker save "$image" -o ~/.cache/trivy-scan/image.tar
    echo "== $image"
    docker run --rm -v ~/.cache/trivy-scan:/scan \
      aquasec/trivy:0.77.0@sha256:6c905f47039ccead7e05e9c452b9a880e02d5a410d7eb6b70fa71fd9f7f54a36 \
      image --quiet --input /scan/image.tar --cache-dir /scan/cache \
        --scanners vuln --ignore-unfixed --severity HIGH,CRITICAL
  done
  rm -f ~/.cache/trivy-scan/image.tar
  ```
  A finding in the gateway image needs a no-cache rebuild; one in a pulled
  image needs a newer pin, if upstream has one. Check whether a finding is
  reachable before acting on it: a Go CVE in `postgres`'s `gosu`, for example,
  is in a program that only drops privileges at startup.

### Backups

```bash
make db-backup       # pg_dump -> backups/postgres/first-<ts>.sql.gz
make prom-snapshot   # TSDB snapshot -> backups/prometheus/
```

Both are safe against a live stack and keep the newest `KEEP` (default 7) in
`BACKUP_DIR`. Prod runs them nightly from cron. `cd` into the checkout first so
`.env` resolves:

```cron
# crontab -e as the service user; adjust the checkout and backup paths
15 2 * * *  cd /opt/inference-gateway && BACKUP_DIR=/var/backups/first KEEP=7 ./scripts/pg-backup.sh    >> /var/log/first-backup.log 2>&1
30 2 * * *  cd /opt/inference-gateway && BACKUP_DIR=/var/backups/first KEEP=7 ./scripts/prom-snapshot.sh >> /var/log/first-backup.log 2>&1
```

Redis is not backed up, by design: see
[Redis restarted or lost its data](#redis-restarted-or-lost-its-data).

```bash
# Restore Postgres:
gunzip -c backups/postgres/first-<ts>.sql.gz \
  | docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" "$POSTGRES_DB"'
```

---

## Managing the catalog

Everything FIRST serves is declared in YAML manifests in
`gateway-api-fixtures/firstv2-manifests/<env>/`. Its README describes the
layout, offline validation, and the review procedure for applying one complete
environment. The controllers then make reality match.

### Plan and apply

`first-admin` talks to the admin API at `http://localhost:9100` (`--base-url`
to change it), using your `alcf-tokens` login.

```bash
first-admin plan  firstv2-manifests/prod/    # review the diff
first-admin apply firstv2-manifests/prod/    # shows a fresh plan, asks to confirm
first-admin audit                            # history of applied ConfigVersions
first-admin audit-detail <uid>               # one version's changes
```

A manifest set is the **complete catalog**: anything live but absent from it is
deleted. To add or change a few resources without owning the whole catalog,
pass `--no-prune`. `export` prints live manifests, optionally filtered by
glob, which makes it a good starting point for a new model:

```bash
first-admin export 'Model.openai/gpt-oss-*' 'sophia/openai/gpt-oss-*' > new-model.yaml
# rename and edit, then:
first-admin plan  --no-prune new-model.yaml
first-admin apply --no-prune new-model.yaml
```

A filtered export is marked partial, and `plan`/`apply` refuse it without
`--no-prune`. Resources are matched by `kind` and `name`, so renaming one
deletes it and creates a new one. Plan-time validation renders every launch
template and resolves every deployment against it, so a broken template fails
the plan rather than a pilot. Concurrent applies are safe: the second one fails
with 409 and must be re-planned.

Inspecting and operating on live state:

```bash
first-admin models ls|get
first-admin clusters ls|get <cluster>                   # with its pilot jobs
first-admin deployments ls|get <deployment>             # pilot deployments list replicas
first-admin deployments logs <replica>                  # tail a live replica's log
first-admin deployments wait tara/my-model --ready 1 --timeout 900
first-admin deployments wait tara/my-model --drained
first-admin set-desired-replicas tara/my-model 2        # manual scale; '-' reads names from stdin
first-admin reconcile-reset PilotDeployment.tara/my-model   # retry now; also clears failure latches
```

The admin console at `http://localhost:9100/admin-console/` shows the same
state in a browser. Its Globus login redirects to that exact URL, so tunnel to
local port 9100.

### Resources

| Kind | Declares |
|---|---|
| `AccessGroup` | Who may use a model: Globus groups and email domains |
| `Model` | The name users request, aliases, endpoints, access group, usage limits, autoscaling signal, retirement |
| `Cluster` | A system: health check, maintenance notice, and optionally a `pilot_system` |
| `LaunchTemplate` | Serve and stop scripts for a family of pilot deployments, with typed parameters |
| `PilotDeployment` | A model on a pilot cluster: launch spec, routing, autoscaling |
| `StaticDeployment` | A fixed backend URL operated by someone else |

#### Access groups

```yaml
kind: AccessGroup
name: public
spec:
  allowed_groups: []      # Globus group UUIDs; [] means no group restriction
  allowed_domains: []     # identity domains;   [] means no domain restriction
```

Both lists are required, so neither can silently become unrestricted. A user
must satisfy every non-empty list. Every Model's `access_group_name` must name
an `AccessGroup` in the same catalog.

#### Models

```yaml
kind: Model
name: openai/gpt-oss-120b
spec:
  access_group_name: public
  supported_endpoints: [chat/completions, responses, messages]
  aliases: [gpt-oss-120b]
  max_model_len: 131072
  sticky_session_duration_min: 30       # prefer the same backend within a session
  usage_limits:                         # per user, per model
    default: {tpm: 100000, burst_tokens: 200000, rpm: 120, burst_requests: 10, max_user_concurrency: 8}
    overrides:
      - {kind: group_id, id: <globus-group-uuid>, tpm: 400000, max_user_concurrency: 32}
  demand_signal:                        # autoscaler input, shared by all deployments
    avg_request_duration_sec: 30
```

Usage limits are token and request buckets: `tpm` and `rpm` are refill rates
and the `burst_*` values are bucket depths, so idle users accrue credit up to
the burst. A rate of `0` disables that bucket. Overrides match by `user_id`,
`username`, or `group_id`, set only the fields they name, and apply in order
(the last match wins). Over-limit requests get 429 with `Retry-After`.

#### Clusters and pilot systems

A `Cluster` with a `pilot_system` can run pilot jobs. Its name must be a DNS
label, because it is part of the pilot TLS name.

```yaml
kind: Cluster
name: tara
spec:
  health_check: {url: https://.../health}
  maintenance_notice: null            # a message shown to users during an outage
  pilot_system:
    scheduler_adapter: first_gateway.platforms.schedulers.globus_compute_pbs:GlobusComputePBSAdapter
    queue: inference
    account: inference_service
    job_walltime_min: 720
    max_num_nodes: 16                 # cluster-wide cap
    max_nodes_per_job: 8
    max_concurrent_jobs: 8
    gpus_per_node: 4
    pilot_max_idle_time_min: 60       # release an idle allocation after this
    workdir: /path/on/shared/fs
    pilot_config_path: /path/to/pilot-runtime.yaml   # staged certs, see Certificates
    pilot_path: /path/to/first-pilot
    nginx_path: /usr/sbin/nginx
    external_port: 9443
    ip_allowlist: [<gateway addresses>]
    node_file_env: PBS_NODEFILE
    submit_script_preamble: |
      export PATH=/opt/pbs/bin:$PATH
```

- **Maintenance.** Setting `maintenance_notice` tells users and the
  controllers that an outage is expected. Backends that are still healthy keep
  serving. No new replicas are added on the cluster, and pending ones wait.
  Requests that find no backend get 503 carrying the notice. Pilots and
  backends lost during maintenance do not count as failures. Remove the notice
  (and apply) when the cluster is back.
- **Start-failure latch.** When `max_consecutive_pilot_start_failures` (default
  3) pilots in a row exit without ever coming up, the cluster stops submitting
  new pilots and a critical alert fires. Placement onto existing pilots
  continues. Fix the cause, then
  `first-admin reconcile-reset Cluster.<name>` (or apply a change to the
  cluster).
- **Scheduler flags.** For the Globus Compute PBS adapter, `scheduler_flags`
  is passed to `qsub`. The GraphQL PBS adapter accepts only a validated
  subset: `-l place=scatter:excl[host]:group=RESOURCE` and
  `-l select=[N:]ngpus=G[:tier1=GROUP][:host=HOST][+...]`, whose counts must
  match FIRST's own node request. Anything else fails before submission.
  Static per-task resources (such as `tier1: x4820c7` to keep a job within one
  chassis) go in `scheduler_config.task_resources`. Explicit `host=` selections
  are a temporary tool; remove them before changing topology.
- **Node limits.** `max_nodes_per_job` caps every job, and `ip_allowlist` may
  not contain `/0` or networks wider than IPv4 `/24` or IPv6 `/64`.
- **Preamble.** `submit_script_preamble` runs before the pilot, which then
  replaces the batch shell (`exec`). An `EXIT` trap in the preamble never runs,
  so do not use it for cleanup.

The cluster's pre-staged pilot runtime file (`pilot_config_path`) holds only the
CA, the cluster's pilot server certificate and key, and `network_interfaces`
(the HSN interfaces the pilot binds, in preference order; under GraphQL PBS list
every HSN interface). The gateway supplies every other pilot setting per job.
Make the file readable only by the pilot service account. The pilot needs `uv`,
NGINX, and `nvidia-smi` on the compute nodes.

#### Launch templates and pilot deployments

```yaml
kind: LaunchTemplate
name: vllm
spec:
  parameters:
    weights_path: {type: str, required: true}
    max_num_seqs: {type: int, default: 32, minimum: 1}
  max_startup_sec: 900
  health_check: {url: http://localhost/health}
  env:
    VLLM_HTTP_TIMEOUT_KEEP_ALIVE: "120"
  serve_script_template: |
    exec vllm serve {{ parameters.weights_path | quote }} \
      --served-model-name {{ runtime.served_model_name | quote }} \
      --uds {{ runtime.uds | quote }} \
      --tensor-parallel-size {{ runtime.gpus_per_node }} \
      --max-model-len {{ runtime.max_model_len }} \
      --max-num-seqs {{ parameters.max_num_seqs }}
---
kind: PilotDeployment
name: tara/openai/gpt-oss-120b
spec:
  cluster_name: tara
  model_name: openai/gpt-oss-120b
  launch_template_name: vllm
  launch_spec:
    served_model_name: openai/gpt-oss-120b
    num_nodes: 1
    gpus_per_node: 4
    parameters:
      weights_path: /path/to/weights
  router_params:
    weight: 1                      # share of traffic, per backend
    max_backend_concurrency: 16    # in-flight requests per replica
  min_replicas: 0
  max_replicas: 3
  scaling_strategy:
    strategy: DemandThresholdStrategy
    scaling_thresholds: [[0.0, 1], [10.0, 2], [20.0, 3]]   # (demand ≥, replicas)
    scale_down_sustain_sec: 7200
```

- **Templates** are Jinja2 with a strict context: `parameters.*`,
  `runtime.*` (`replica_name`, `served_model_name`, `uds`, `num_nodes`,
  `gpus_per_node`, `gpus_by_host`, `env`, `max_model_len`), and the `quote`
  filter. Always `quote` strings. Parameter types are `str`, `int`, `float`,
  and `json` (a native YAML object, encoded once as JSON; do not add `tojson`).
  Deployment details are visible to admins, so never put credentials in
  parameters.
- **Metrics** must be served at a path ending in `/metrics`; that is all
  Prometheus's certificate may reach on a pilot.
- **Autoscaling.** Without `scaling_strategy`, a deployment is scaled only by
  hand (`set-desired-replicas`). With one, demand (in-flight requests plus
  turned-away requests) picks a rung on `scaling_thresholds`, clamped to
  `[min_replicas, max_replicas]`. Scale-up is immediate and scale-down waits
  for `scale_down_sustain_sec`. At zero replicas, the first request starts one
  (`immediate_cold_start`) and the client sees 503 with a startup ETA.
  Deployments of the same model share one demand signal, so a higher ladder on
  one deployment makes it overflow capacity for another.
- **Launch failures.** After `max_consecutive_launch_failures` replicas fail to
  start, the deployment is pinned to zero replicas and shows as `failed`.
  `set-desired-replicas` or `reconcile-reset` clears it.
- **Changes do not restart replicas.** Running replicas keep their launch
  configuration; new ones get the new one. To roll out an engine upgrade with
  no downtime, either scale up, wait for the new replicas, and scale back down
  (the oldest drain first), or add a second deployment with a new template at
  a small `weight` as a canary, shift weight across applies, then remove the
  old deployment.

#### Static deployments

```yaml
kind: StaticDeployment
name: minerva/inkling-2-small
spec:
  cluster_name: minerva
  model_name: inkling-2-small
  upstream_model_name: inkling-2-small
  api_url: https://host.example.org:9443/models/inkling-2-small
  api_key: env_var://FIRST_UPSTREAM_KEY_MINERVA_DIRECT
  mtls:                                         # only if the upstream requires it
    ca_file: /run/secrets/upstream/minerva/ca.crt
    cert_file: /run/secrets/upstream/minerva/client.crt
    key_file: /run/secrets/upstream/minerva/client.key
  health_check: {url: https://host.example.org:9443/models/inkling-2-small/health}
```

The URL must be `https`. FIRST only health-checks a static deployment and
routes to it while it is healthy. To scrape its metrics through mTLS, add a
Prometheus job for its certificate set (template at the end of
`deploy/prometheus.yml`).

### Retiring models and deployments

- **Retire a whole model:** set `retired: true` on the Model. Requests get 410.
- **Retire one deployment of a shared model:** remove the deployment from the
  catalog and record its former identity on the Model, optionally pointing
  users at a replacement model:

  ```yaml
  retired_deployments:
    - name: minerva/beam-1.0-bf16
      cluster_name: minerva
      replacement:                    # optional
        cluster_name: tara
        model_name: beam-1.0-fp8
        base_url: https://inference-api.alcf.anl.gov/api/federated/v1
  ```

Requests pinned to a retired deployment get a JSON 410 `deployment_retired`.
When the user may access the replacement model, `error.info` names it. FIRST
never silently redirects. The replacement target must exist and not be
retired. Stop the old serving job only after the 410 and the replacement have
been verified in production.

---

## Certificates

The gateway reaches pilots over mutual TLS with a private CA per environment.
No running service holds the CA key. Certificates are issued offline with
`pilot-certmanager` (shipped with `first-gateway`) on a trusted admin host,
never on the gateway or a cluster.

| Identity | Holder | May reach on a pilot |
|---|---|---|
| `CN=first-pilot`, SAN `<cluster>.first-pilot.internal` | Pilot NGINX on that cluster | (server) |
| `CN=first-control` | `controller-manager` | Everything |
| `CN=first-router` | `inference-gateway` | `/replicas/…` and `GET /control/logs/…` |
| `CN=first-metrics` | `prometheus` | `GET …/metrics` only |
| `CN=first-prometheus` | Prometheus's own HTTPS listener | (server) |

Clients dial pilots by IP but verify the cluster's name, so a server
certificate staged on one cluster is rejected for any other.

**Issuing a set:**

```bash
pilot-certmanager standard --dir pki-prod/ --ca-name "FIRST Pilot CA (prod)" \
    --cluster tara --cluster sophia \
    --prometheus-dns data-portal-dev-vmw-01.cels.anl.gov
```

This creates the CA only if the directory has none, then (re)issues every pilot
server certificate, the Prometheus pair, and the three client pairs. Keys are EC
P-256; leaves last 365 days (`--days`) and the CA 10 years. `make pki` issues a
throwaway set for development.

| File | Goes to |
|---|---|
| `ca.key` | Offline storage only. Never deployed. |
| `ca.crt` | Gateway `pki/`, each cluster's pilot runtime file, and FIRST-analytics |
| `pilot-server-<cluster>.{crt,key}` | That cluster's pilot runtime file only |
| `first-{control,router,metrics,prometheus}.{crt,key}` | Gateway `pki/` |

The health alerter warns 30 days before the client certificates expire. A
pilot refuses to start if its server certificate expires within its walltime,
so renew at least one walltime early.

**Renewing** (yearly; same CA):

1. Re-run `standard` against the same directory with the same `--cluster` and
   `--prometheus-*` options.
2. Replace the files in the gateway's `pki/`, then recreate the services that
   read them, without a bare `up` on the gateway:
   ```bash
   docker compose up -d --no-deps --force-recreate controller-manager prometheus
   make prod-rollout
   ```
3. Replace `server_crt` and `server_key` in each cluster's pilot runtime file.
   Running pilots keep their old certificate until they exit.

**Adding a pilot cluster:**

1. `pilot-certmanager pilot-server <cluster>` against the environment's CA.
2. Write the cluster's pilot runtime file (`pilot_config_path`), readable only
   by the pilot service account (`chmod 600`):
   ```yaml
   ca_crt: |
     -----BEGIN CERTIFICATE-----
     ...
   server_crt: |            # pilot-server-<cluster>.crt
     ...
   server_key: |            # pilot-server-<cluster>.key
     ...
   network_interfaces: [hsn0]
   ```
3. Add a `pilot-<cluster>` scrape job to `deploy/prometheus.yml` (copy an
   existing one; set `pilot_cluster=<cluster>` and
   `server_name: <cluster>.first-pilot.internal`). Without it, the cluster's
   replicas are not scraped.

**Suspected key leak.** There is no CRL, so replace the CA:

1. Run `standard` into an empty directory. It creates a new CA.
2. Stage the new `ca.crt` and server pair in every cluster's runtime file, and
   the new files in the gateway's `pki/`. Recreate the services as in renewal.
3. Terminate running pilot jobs; they still trust the old CA. The controllers
   resubmit them.
4. Stage the new `ca.crt` in FIRST-analytics, and destroy the old CA key.

---

## Node admission and quarantine

A pilot can screen every node of its allocation before serving. If a node
fails, the pilot takes the configured action and exits; the gateway sees an
ordinary failed pilot and submits a replacement.

```yaml
pilot_system:
  node_admission:
    checks: [tcp_self_connect, gpu_count, gpu_memory_free, gpu_ecc_errors]
    tcp_probe_port: 20005          # site-approved, unused port; required by tcp_self_connect
    on_failure: pbs_quarantine     # or "exit" (default)
    environment: prod              # required by pbs_quarantine
    minimum_free_memory_fraction: 0.95
    memory_reserve_mib: 256
    quarantine_walltime_min: 10080
    max_quarantined_nodes: 8
```

With no `checks`, nothing runs. A fault counts only if a second sample repeats
it. A check that cannot run (sampling failure, occupied port, missing
interface) fails the pilot start without blaming any node. `tcp_self_connect`
binds a temporary listener on the probe port and connects to it through the
node's first configured HSN address. Checks run only at pilot startup.

**`pbs_quarantine`** submits, for each failing node, a job named
`first_quar_<environment>_<host>` that holds exactly that host and sleeps, so
PBS places nothing else there. These PBS jobs are the only record of a
quarantine. Their `FIRST_QUAR_*` variables carry the reason, the source pilot
job, and the path of an evidence file in the pilot workdir. Dev and Prod share
the PBS account, but each environment manages only its own quarantine jobs.
A node already quarantined is not submitted again, and nothing more is
submitted past `max_quarantined_nodes`. The health alerter posts each
quarantine to Slack and clears the alert when the job ends.

To release a node after remediation, `qdel` its quarantine job. A quarantine
also ends at its walltime. Either way, the next pilot to land on the node
screens it again. The pilot needs `qstat`, `qsub`, and `qdel` on its `PATH`.

---

## Monitoring

### Health alerts

The health alerter in the controller manager posts to Slack
(`FIRST_HEALTH_SLACK_BOT_TOKEN`, `FIRST_HEALTH_SLACK_CHANNEL`). Alerts are
debounced, threaded, and cleared on recovery.

| Check | Alerts when |
|---|---|
| Cluster health | A cluster's health check fails, or it enters maintenance (info) |
| Pilot starts | A cluster has latched on consecutive pilot start failures |
| Schedulers | A cluster's scheduler cannot be polled |
| Pilot deployments | A deployment is `failed` or `halted`. `failed` usually means every replica is unhealthy; it is ignored during maintenance. |
| Pilot jobs, replicas | A job or replica is stuck or unreachable |
| Static deployments | A static backend is unhealthy |
| Gateway errors | The gateway returns 500s, or a deployment fails at least half its dispatched attempts |
| Quarantined nodes | A node quarantine job is queued or running |
| Database | Postgres is unreachable (a Redis outage silences the alerter itself) |
| Client certificate | The gateway's client certificates expire within 30 days |
| Host disk | A watched filesystem is over 70/80/90% full |
| Log shipping | See [Log shipping](#log-shipping) |

Faults that heal by replacement do not alert. Every 6 hours, if there were any,
one advisory counts the replicas that ended in `error` or `start_timeout` and
the pilot jobs that ended more than 10 minutes before their walltime, with the
last error in its thread. It has no recovery message. Idle pilots that the
controller retired and clusters under maintenance are left out. `degraded`
deployments appear only in the daily digest.

Disk alerts see only filesystems mounted into the controller under
`/run/disk-watch/<label>`: `docker-data` (Docker's data root) and `checkout`
(this checkout). To watch another filesystem, mount an empty directory from it
the same way.

### Prometheus

Prometheus scrapes the gateway replicas, the controller manager, and every
backend. Pilot replicas are found automatically; each pilot cluster needs one
`pilot-<cluster>` job in `deploy/prometheus.yml`. Prometheus is published only
on `127.0.0.1:9090` (HTTPS; trust `pki/ca.crt`). The analytics Grafana reaches
it only through `prometheus-analytics-proxy`, which serves the read-only query
API and answers 403 to everything else.

Useful metrics from the controller manager: `controller_reconcile_total`,
`controller_poll_interval_used_fraction` (near 1 means a controller is falling
behind), and `controller_worker_restarts_total`. The autoscaler exports
`autoscaler_desired_replicas`, `autoscaler_model_demand_ewma`, and
`autoscaler_model_capacity_rejects_total`, the turned-away requests that feed
the demand signal. The Control Plane dashboard graphs all three. Its
`/controllers` page shows each worker's heartbeats, errors, and restarts.

### Dashboards and analytics

Dashboards live in the analytics Grafana at
<https://inference-api.alcf.anl.gov/dashboard/>, deployed from FIRST-analytics:
control-plane and vLLM dashboards from Prometheus, and usage dashboards from
ClickHouse. Its README covers deployment, the ClickHouse users, schema upgrades,
and the security model. Usage rows come from the gateway's structured events
(see the [Developer's Guide](developer-guide.md#9-structured-logging));
ClickHouse never receives request or response content.

### Log shipping

The gateway VM is only a short-term buffer. Two kinds of data leave it
continuously:

| Data | Shipped by | Destination |
|---|---|---|
| Structured logs (the gateway's stdout, JSONL) | `vector` | S3 archive (gzipped, every 5 min) and ClickHouse (the three events only, without bodies) |
| Bodies of 2,000 bytes or more (one file each) | `prompt-shipper` (`rclone move`) | S3, then deleted locally |

S3 layout, by UTC day, in `inference-service-{dev,prod}`:

```text
v2/raw/logs/YYYY/MM/DD/<time>-<uuid>.jsonl.gz
v2/raw/large-requests/YYYY/MM/DD/<request_id>.json
v2/raw/large-responses/YYYY/MM/DD/<request_id>.json
```

After an outage of S3, ClickHouse, or Vector itself, shipping resumes where it
stopped, with nothing to do. Duplicates from a crash are collapsed in
ClickHouse. Data is lost only if an outage outlasts the local limits:

| Data | Local limit | If shipping stops |
|---|---|---|
| Gateway logs | 80 × 500 MB (about two weeks) | Docker deletes the oldest file, including lines Vector had not read |
| Large bodies | 14 days | Older files are deleted even if never uploaded. At v1's peak volume (40 GB a day), a stalled shipper fills a 250 GB disk in about four days. |
| Vector disk buffers | 1 GB per sink | Vector stops reading until the sink recovers |
| Other containers' logs (controller manager, Postgres, ...) | 3 × 10 MB | Never shipped |

The log-shipping alerts (every two minutes in prod):

| Alert | Look at |
|---|---|
| Vector down, a sink silent for 15 min, buffer over 50%, dropped events | `docker compose logs vector` |
| No gateway lines for 30 min | `DOCKER_ROOT_DIR` and the gateway's `logging:` config |
| Prompt shipper not running, failing, or backlogged (a file waiting over 1 day is critical) | `docker compose logs prompt-shipper` |
| Prompt shipper deleted files | The 14-day limit removed unshipped files; restart the service to clear |

**Setup:** fill in `.env.secret.log-shipping`, put the CA certificates in
`pki/log-shipping/`, set `COMPOSE_PROFILES=log-shipping` (and `DOCKER_ROOT_DIR`
if Docker's root is not `/var/lib/docker`), run `make prod-init`, and start the
stack. `./scripts/verify-log-shipping.sh` sends a marked request end to end
and waits for ClickHouse and S3 to accept it. Vector does not expand
`${VARS}` in its config, and `vector validate` does not resolve its secrets,
so test a config change by restarting the service and reading its logs.

### Who started this replica?

`first-admin audit` shows who applied each catalog version. On the cluster,
the pilot's `workdir/audit/` logs every control request with the caller's
certificate (denied ones too), and `workdir/replicas/<name>/` holds the exact
scripts the replica ran.

---

## When things go wrong

### First look

```bash
docker compose ps
docker compose logs inference-gateway --since=10m
docker compose logs controller-manager --since=10m
curl -s localhost:9100/controllers | jq        # each controller's heartbeats, errors, restarts
```

Save the controller manager's logs as soon as you see a problem
(`docker compose logs controller-manager > cm.log`). Only about 30 MB of them
are kept, and they are not shipped. Gateway logs are kept on the VM for about
two weeks and archived in S3.

### Triage errors with the error miner

`scripts/gateway_error_miner.py` is the fastest way from "users are getting
errors" to a cause. It reads every gateway replica's logs, joins each request's
events, and groups failed requests by time window, user, model, deployment,
and status. Under each group it prints the reasons, a sample request ID, and
the deduplicated warnings and condensed tracebacks behind them.

```bash
python3 scripts/gateway_error_miner.py                          # last 5 minutes
python3 scripts/gateway_error_miner.py --since 1h --bucket 15   # 15-minute windows
python3 scripts/gateway_error_miner.py --since 1h --ignore-status 401,404
python3 scripts/gateway_error_miner.py --input saved.log        # saved `docker compose logs`
```

Rows marked `(recovered)` are requests that succeeded only after a retry; a
failing backend often shows up there first. The script needs only Python 3.9+
and the `docker` group, from any directory. To run your checkout's copy from a
laptop without installing it on the host:

```bash
gwerr() {
    ssh gateway-vm python3 - "$(printf '%q ' "$@")" \
        < ~/code/inference-gateway/scripts/gateway_error_miner.py
}
gwerr --since 30m
```

A user reporting a 500 can quote `error.error_id` from the response body:
`docker compose logs inference-gateway --since=1h | grep <error_id>` finds its
traceback.

### Why did a deployment scale?

A deployment at zero replicas starts on its model's first turned-away request:
one 503 is enough. Usage dashboards show no traffic for such a model, because
nothing was served.


Open the Control Plane dashboard's Pilot Autoscaler row. It shows capacity
rejects by model beside desired replicas, and lists the models turning requests
away.

### What users' errors mean

| Users see | Cause | What to do |
|---|---|---|
| 503 with a startup ETA | A normal cold start | `first-admin deployments get <name>` shows progress |
| 503 that never turns into a response | The pilot job is queued or failing | `first-admin clusters get <cluster>`, then `first-admin deployments logs <replica>` |
| 503 quoting a maintenance notice | The cluster's `maintenance_notice` is set | Expected; remove the notice when the cluster is back |
| 404 for a model that exists | This gateway replica's router config lacks it | See [Redis restarted or lost its data](#redis-restarted-or-lost-its-data) |
| 429 from the gateway | The user's own quota for that model | Adjust `usage_limits` with an override if justified |
| 429 "from your IP address" | The host nginx's per-address limit | Usually one client in a tight loop |
| 502 / 504 | Every backend attempt failed | The gateway-errors alert names the deployment; check its replicas and pilot |
| 500 | A gateway bug | The error miner, or grep the `error_id` |

### Deployment and cluster problems

| Symptom | What to do |
|---|---|
| Deployment `failed` | Its replicas failed to start `max_consecutive_launch_failures` times in a row. Read the replica logs, fix the template or spec, then `set-desired-replicas` or `reconcile-reset`. |
| Cluster submits no pilots | A maintenance notice is set, a cluster cap is reached, or the start-failure latch tripped (Slack alert). Fix the cause, then `first-admin reconcile-reset Cluster.<name>`. |
| A resource keeps failing to reconcile | `first-admin clusters get` / `deployments get` show `reconcile_last_error`. Retries back off up to hourly; `reconcile-reset` retries now. |
| A bad GPU node keeps failing pilots | Turn on [node admission](#node-admission-and-quarantine) with `pbs_quarantine`. |

**Debugging a pilot from a login node.** Every pilot request can be reproduced
with `curl --cert` against `https://<node>:<port>/control/status`, using the
`first-control` pair. A finished replica's logs are in
`<workdir>/replicas/<name>/` on the cluster.

### Redis restarted or lost its data

**Don't panic.** Redis holds only fast-moving state: live counters, quotas,
caches, and the published router config. Every model, deployment, replica, and
pilot job is recorded in Postgres, and losing Redis never stops anything on the
clusters.

**While Redis is down,** the gateway cannot admit requests. A restart of a few
seconds is ridden through: Redis commands retry for 10 to 20 seconds, and
requests just pause. A longer outage fails requests with 500s. **Slack stays
quiet:** the health alerter keeps its own state in Redis, so it cannot post
until Redis is back. Controllers pause and resume on their own.

**What is lost.** A planned restart (`docker compose restart redis`) loses
nothing, because Redis saves on shutdown. A crash rolls Redis back to its last
snapshot, up to 15 minutes old, and a lost volume starts empty. The effects of
the rollback:

| Lost | Effect | Recovers |
|---|---|---|
| In-flight counters | Requests in flight at the time are forgotten, so backends and users can briefly exceed their concurrency limits | As those requests finish |
| Quota buckets | Every user starts with a full burst | At once |
| Token cache | Each user's next request is re-checked with Globus, a little slower | At once |
| Sticky sessions, token estimates | The next turn may miss the backend's prompt cache; pre-flight token estimates use defaults | Within a few requests |
| Autoscaler state | Pending scale-downs restart their sustain clock, so scale-down is delayed, never hastened. Desired replica counts are in Postgres. | Within one `scale_down_sustain_sec` |
| Health-alert state | Slack may announce open alerts again, and old threads may never get their "recovered" reply | — |
| Router config | See below | After the recipe below |

**Then refresh the router config.** Gateway replicas that were already running
keep routing with their in-memory copy, so traffic keeps flowing. But the
config's version number can rewind with Redis. A replica started afterwards
(by a rollout, or a container restart) may load an old config, or none at all
and answer 404 for every model. If the controller manager restarts, running
replicas ignore what it publishes until the version catches up. After any Redis
crash or data loss, do this:

```bash
docker compose restart controller-manager      # republishes the config from Postgres
# after about 15 seconds, check that it is there:
docker compose exec -T redis redis-cli -s /run/redis/redis.sock -n 1 GET router-cfg \
  | jq '.version, (.models | length)'
make prod-rollout                               # every replica loads it fresh
```

### The controller manager is down

Inference keeps working against the last published router config. Nothing
changes in the fleet: no scaling, no replacements, and no new cold starts.
Running pilot jobs reach their walltime and are not replaced, so restart it
within hours, not days. It is always safe to restart:
`docker compose up -d --no-deps controller-manager`.

### Postgres is down

Inference keeps working: the request path reads only Redis. Catalog listings
(`alcf-ai models ls`), `first-admin`, and the controllers fail until it is
back, and the Database alert fires. To restore from a backup, see
[Backups](#backups).

### A cluster is down or going into maintenance

Set the cluster's `maintenance_notice` and apply it (`--no-prune` with just the
Cluster). Healthy backends keep serving. No new replicas start there, and
requests that find no backend get a 503 quoting the notice. Pilots lost during
maintenance do not count as failures. Federated requests keep flowing to the
model's deployments on other clusters. Remove the notice and apply again when
the cluster is back.

### Taking the whole service down

For maintenance on the gateway VM itself, `touch /var/www/maintenance_on` makes
the host nginx answer every request with a JSON 503 maintenance message.
Remove the file to resume. No reload is needed.

### The disk is filling up

The host-disk alert names the filesystem. The usual cause is log shipping:
when `prompt-shipper` or Vector stops, large bodies and gateway logs pile up
(see [Log shipping](#log-shipping)). Fix the shipper first, then check
`docker system df` for old images and build cache
(`docker image prune`, `docker builder prune`).

**Never** run `make db-reset` against a prod stack. It deletes the dev volumes
by name; prod volumes are external and survive `docker compose down -v`.

---

## Site notes

### Minerva monitoring

Minerva's models are static deployments behind a login-node gateway. Its compute
nodes are scraped through exactly one login-node **origin**, which is site state
rather than checked-in configuration:

- `deploy/prometheus-scrape.d/minerva-compute.yml` (gitignored; back it up with
  site state) holds the `minerva-vllm` and `minerva-node` HTTP-SD jobs for the
  selected origin. Create it once with
  `python3 scripts/minerva-monitoring.py bootstrap --origin <login host>`, and
  validate it with `make minerva-monitoring-check`. Bootstrap refuses to
  overwrite an existing selection.
- `minerva-login01-node.yml` and `minerva-login03-node.yml` scrape each login
  host's own exporter at a fixed target. They stay in place through every
  handover, and a stopped host shows as `up=0`. Never list a login host in the
  general node inventory too, or it is scraped twice.

When the serving login node changes, the origin is switched with the login
gateway's `bin/login-rollout monitoring` workflow. Only one origin is ever
scraped. Prepare discovery on the new origin, verify fresh samples for the same
compute identities, and only then demote the old one. Reload Prometheus alone
(validate with `promtool`, then HUP); do not run a release-wide rollout for a
monitoring change. A healthy scrape is not evidence that inference works:
verify the catalog and health checks separately.

### Per-model runbooks

Model-specific launch configurations, qualification notes, and onboarding
procedures live in `gateway-api-fixtures` (its README and `docs/`).
