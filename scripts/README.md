# Scripts

Helpers for running and maintaining the Compose stacks. All are safe to run
against a live stack. Backup destinations are configurable via `BACKUP_DIR`
(default `./backups`, gitignored).

| Script | What it does | Make target |
| --- | --- | --- |
| `prod-rollout.sh` | Release a new gateway image in prod with no downtime and no lost logs ([docs](../docs/deployment/docker.md#rolling-out-the-gateway)) | `make prod-rollout` |
| `first-nginx-switch` | The root-only nginx step of `prod-rollout.sh`; runs from a root-owned copy in `/usr/local/sbin` | — |
| `pg-backup.sh` | `pg_dump` the database to a gzipped SQL file, keep last N | `make db-backup` |
| `prom-snapshot.sh` | Snapshot the Prometheus TSDB to a tarball, keep last N | `make prom-snapshot` |
| `verify-log-shipping.sh` | End-to-end check that logs and large bodies reach S3 and ClickHouse ([docs](../docs/deployment/log-shipping.md)) | — |
| `export_admin_openapi.py` | Write the admin API OpenAPI schema from the app, no stack needed (feeds the admin console SDK) | `make admin-sdk` |
| `gateway_error_miner.py` | Triage recent gateway errors: failed requests rolled up by window/user/model/deployment/code, with their deduplicated warnings and condensed tracebacks | — |
| `dozzle.sh` | Throwaway browser log viewer for the dev stack (not in compose) | — |
| `check-auth-parity.py` | Read-only comparison of V1 dotenv and rendered V2 Compose auth gates | — |
| `sam3_create_webdataset.py` | Bundle images + prompts into WebDataset shards for `alcf-ai sam3 submit-batch` | — |
| `sam3_preview.py` | Render SAM3 results (masks + boxes) to PNG previews | — |

Compose helpers pick up the stack selected by `COMPOSE_FILE` (set in `.env`), so
the same commands work for dev and prod. The auth parity checker takes explicit
inputs instead; see the [cutover checklist](../docs/deployment/docker.md#v1-to-v2-auth-cutover-gate).

## Backups

```bash
# Defaults: ./backups, keep 7
make db-backup
make prom-snapshot

# Custom location / retention
BACKUP_DIR=/var/backups/first KEEP=14 ./scripts/pg-backup.sh
```

- **Postgres** — full `pg_dump` (the DB is small). Restore with:
  ```bash
  gunzip -c backups/postgres/first-<stamp>.sql.gz \
    | docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" "$POSTGRES_DB"'
  ```
- **Prometheus** — TSDB snapshot tarball for offline restore/analysis. Extract the
  tarball into a Prometheus `--storage.tsdb.path` to inspect it. Requires the admin
  API, which is enabled in `deploy/compose.yaml`. Snapshots use verified HTTPS via
  `PROM_CA` (default `pki/ca.crt`) and `PROM_URL` (default
  `https://127.0.0.1:9090`).

## Nightly cron (prod)

Run backups nightly and keep the last 7. `cd` into the repo first so `COMPOSE_FILE`
from `.env` resolves and `BACKUP_DIR` lands on persistent storage. Example crontab
(`crontab -e`):

```cron
# m h dom mon dow  command
15 2 * * *  cd /opt/inference-gateway && BACKUP_DIR=/var/backups/first KEEP=7 ./scripts/pg-backup.sh    >> /var/log/first-backup.log 2>&1
30 2 * * *  cd /opt/inference-gateway && BACKUP_DIR=/var/backups/first KEEP=7 ./scripts/prom-snapshot.sh >> /var/log/first-backup.log 2>&1
```

Rotation is built in: each run deletes everything older than the newest `KEEP`.

## Image model helpers

The `alcf-ai` SDK stays free of numpy/matplotlib/Pillow.  The data-prep and
visualization helpers for the SAM3 task model live here as standalone scripts
with inline dependency metadata, so `uv run` installs what they need:

```bash
# Bundle all .tiff files in a directory with 3 prompts into 100-image shards:
uv run scripts/sam3_create_webdataset.py /path/to/tiff-stack .tiff \
    "Phloem Fibers" "Hydrated Xylem vessels" "Air-based Pith cells" \
    --output-dir test-wds --shard-size 100 --num-workers 4

# Preview a single-image result:
alcf-ai sam3 submit-image photo.jpg "Baguette" -o result.json --save-labelmap labels.npy
uv run scripts/sam3_preview.py image photo.jpg result.json labels.npy preview.png

# Preview every image in a batch shard:
uv run scripts/sam3_preview.py batch shard-00004.tar shard-00004.results.tar
```
