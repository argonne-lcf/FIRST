# Log Shipping

The gateway VM is a short-term buffer for two kinds of data. Both leave the VM
continuously, and the health alerter posts to Slack when either stops.

| Data | Written by the gateway as | Shipped by | Destination |
|---|---|---|---|
| Structured logs (JSONL, one line per event) | stdout | `vector` | S3 archive **and** ClickHouse |
| Large bodies (requests and responses of 2,000 bytes or more) | one file each | `prompt-shipper` (rclone) | S3, then **deleted locally** |

V1 is retired. Its data already in S3 stays where it was written
([V1 archive](#v1-archive)).

```mermaid
flowchart LR
  subgraph VM["Gateway VM"]
    GW2["V2 gateway<br/>(container)"] -- stdout --> DL["Docker json-file logs<br/>40 GB cap"]
    GW2 -- large bodies --> PR[("prompt records<br/>volume")]
    DL --> VEC["vector"]
    PR --> PS["prompt-shipper"]
    VEC -. metrics .-> PROM["prometheus"]
    PS -. status file .-> CM["controller-manager<br/>health alerter"]
    PROM -.-> CM
  end
  VEC -- "gzipped JSONL, every 5 min" --> S3[("S3")]
  VEC -- "batched inserts" --> CH[("ClickHouse")]
  PS -- "move" --> S3
  CM -- alerts --> SL["Slack"]
```

## What runs

Both services are in `deploy/compose.yaml` behind the `log-shipping` profile, so
a laptop stack does not start them.

**`vector`** reads log files and never the Docker socket:

- Docker's own `json-file` logs for the `inference-gateway` container
  (`deploy/log-shipping/vector/v2.yaml`). It keeps a read position, so after an
  outage it resumes where it stopped. Docker's retained log files are the backlog.
- Every line goes to the S3 archive unchanged.
- ClickHouse gets one row per line, parsed by `gateway_logs.vrl`. Only the
  structured events are inserted: `RequestLog`, `ResponseLog` and
  `InferenceLog`. Access lines, application logs and tracebacks stay in the
  archive.
- The line itself stays out of ClickHouse; only its parsed columns go in.
  Request and response content (`body`) is dropped outright. Only the S3
  archive and the prompt store hold content.
- `raw` holds each row's delivery identity: the event's `event_id`, or the
  SHA-256 of the line if it has none. `gateway_logs` collapses rows on it, so
  it must never be empty.
- Each sink has a 1 GB disk buffer and retries forever. A line is marked read
  only after both sinks have it, so a crash re-sends lines and never skips them.
  A re-sent line has the same identity, so `gateway_logs` collapses it; the
  archive may hold it twice.

**`prompt-shipper`** runs `rclone move` every 5 minutes
(`deploy/log-shipping/ship-prompts.sh`):

- A file is uploaded with its MD5, which S3 checks against what it received,
  and only then deleted locally. A failed upload leaves the file for the next
  cycle. Oldest files go first.
- Files younger than 5 minutes are skipped: the gateway may still be writing them.
- It runs as uid 900, the gateway's user. The gateway writes these files `0600`
  in `0700` directories.

It was sized for V1's peak volume, about 250,000 files and 40 GB a day: it
uploads without listing the destination, and both services are capped at one CPU.

S3 layout (`inference-service-dev` / `inference-service-prod`). Everything is
filed by UTC day:

```text
v2/raw/logs/2026/11/10/20261110T141947Z-<uuid>.jsonl.gz
v2/raw/large-requests/2026/11/10/<request_id>.json
v2/raw/large-responses/2026/11/10/<request_id>.json
```

## Retention on the VM

| Data | Local limit | When shipping is down |
|---|---|---|
| Structured logs (Docker `json-file`) | 80 files of 500 MB: 40 GB, over two weeks | Docker deletes the oldest file. Lines Vector had not read are lost. |
| Large bodies | 14 days | A file older than 14 days is deleted **even if it never uploaded**. Not in a shipper's first day, and not while it is still working off a backlog. |
| Vector disk buffers | 1 GB per sink | Vector stops reading until the sink recovers. |
| Other containers' logs | 3 files of 10 MB | Not shipped. |

The 40 GB figure assumes about 2.5 GB of gateway log per day (V1 wrote 1.8 GB;
Docker's JSON wrapping adds about a third). Change `max-file` on
`inference-gateway` in `deploy/compose.yaml` if the real volume differs; the
limit is by size, so a busier gateway has a shorter window.

!!! warning "Large bodies fill the disk long before 14 days"
    At 40 GB a day, a stalled prompt shipper fills a 250 GB disk in about four
    days. The 14-day limit bounds how old a file can get, not how much disk is
    used. The backlog alert (warning at 1 hour, critical at 1 day) and the
    existing disk alerts (70/80/90%) are the early warning.

## Alerts

`check_log_shipping` in the health alerter
(`health_alerter/log_shipping.py`) runs every two minutes where
`FIRST_LOG_SHIPPING__PROMPT_SHIPPERS` is set (`.env.prod` sets it).

| Alert | Meaning | Look at |
|---|---|---|
| Vector is down / no `vector` target | The container is not running, or failed to start | `docker compose logs vector` |
| Sink has sent nothing for 15m | ClickHouse or S3 is refusing or unreachable | the same; the sink retries by itself |
| Disk buffer over 50% full | A long sink outage. At 100% Vector stops reading | the sink's alert |
| Dropped events / errors | Lines discarded, or a file could not be read | `docker compose logs vector` |
| No V2 lines for 30m | Vector is not reading the gateway's Docker logs | `DOCKER_ROOT_DIR`, the gateway's `logging:` |
| Prompt shipper: not running | No status file, or none for 45 minutes | `docker compose ps prompt-shipper` |
| Prompt shipper: failing (warn) | 3 failed cycles, or a file waiting over 1 hour | `docker compose logs prompt-shipper` |
| Prompt shipper: backlog (crit) | A file has waited over 1 day. Deletion is at 14 days | the same |
| Prompt shipper: deleted files | The 14-day limit removed files that never uploaded | restart the service to clear the alert |

The Vector rules are PromQL in `log_shipping.py`; paste one into Prometheus
(<https://127.0.0.1:9090>, trusting `pki/ca.crt`) to see what it sees. If Prometheus
check fails, and a failed check is also posted to Slack.

## Setup

1. **Settings.** Copy `.env.log-shipping.example` to `.env.secret.log-shipping`
   and fill it in: the bucket, its read-write key pair, and the ClickHouse
   password. Only `vector` and `prompt-shipper` read it. Put the two CA
   certificates it names in `pki/log-shipping/`:

        pki/log-shipping/s3-ca.pem           # the Camel S3 endpoint's CA
        pki/log-shipping/clickhouse-ca.crt   # the ClickHouse CA

    Make them world-readable (`chmod 755 pki/log-shipping`, `chmod 644` the
    certificates). `vector` is root with every capability dropped, so it reads
    only what the permission bits allow, and it fails to start on a CA file it
    cannot open. They are public certificates, not secrets.

2. **`.env`** on the host:

        COMPOSE_PROFILES=log-shipping
        # Only if `docker info -f '{{.DockerRootDir}}'` is not /var/lib/docker
        # (snap installs use /var/snap/docker/common/var-lib-docker):
        DOCKER_ROOT_DIR=/var/snap/docker/common/var-lib-docker

    `make prod-rollout` sets the profile and the overlays itself; the systemd
    unit and plain `docker compose` read `.env`.

3. **Health check.** Prod has it on (`.env.prod`). On another host, give
   `controller-manager` `FIRST_LOG_SHIPPING__PROMPT_SHIPPERS=["v2"]`.

4. **Start.** `make prod-init` once (creates `vector_data_prod`), then
   `docker compose up -d`. The first start recreates `inference-gateway`, because its
   log driver changes to `json-file`.

5. **Verify.**

        ./scripts/verify-log-shipping.sh

    It moves a test prompt file to S3, sends a marked request (a 404) through
    the gateway, and waits for ClickHouse and S3 to accept it (about 7 minutes).

!!! note "Testing a Vector config change"
    Vector 0.58 does not expand `${VARS}` in its config. Values come from
    `vector/settings.sh`, a Vector secrets backend that reads the container's
    environment. `vector validate` does not run it, so check a change by
    restarting the service and reading `docker compose logs vector`.

## V1 archive

V1 retired in December 2026; its shipping (`compose.v1-logs.yaml`,
`vector/v1.yaml`, `prompt-shipper-v1`) was removed from this repo after its
last files were shipped. What it left in S3 stays:

```text
v1/raw/vector-logs/YYYY/MM/DD/<time>-<uuid>.jsonl.gz   (shipped by this stack)
v1/raw/large-requests/<request_id>.json                (flat)
v1/raw/logs/out.log.<date>                             (whole daily files, pre-Vector)
```

V1 rows in ClickHouse have `raw` set to the SHA-256 of the line (V1 lines carry
no event id); `gateway_logs.vrl` still handles that case for the backfill.
