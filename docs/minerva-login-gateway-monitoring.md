# Minerva login-gateway monitoring handover

This is a monitoring-only configuration. It does not select an inference
deployment, alter a model identifier, user authorization, sticky state, a PBS
job, or a registry lease. FIRST V2's catalog and health/direct API checks must
be refreshed independently; a healthy scrape is not inference validation.

## Topology

`minerva-vllm` and `minerva-node` each have one HTTPS HTTP-SD origin. When the
reviewed login-02 service origin is backed by physical login-03, both use the
existing mTLS client and verified TLS 1.3 service hostname:

```text
Prometheus -> login-02 service origin :9443 -> physical login-03 NGINX
               -> focused discovery of registered workers and allowed nodes
```

The service SAN does not establish physical ownership. Verify the current
catalog-selected origin, certificate Common Name, five deployment identities
and health with the reviewed `bin/login-rollout status` before each change. If
that origin is already selected, do not perform another routing handover.

The destination NGINX must privately qualify the existing compute-worker
discovery and all DGX identities before this configuration is promoted. Its
discovery must keep the exact
`exporter_type`, `instance`, `node`, `node_class`, port and incarnation labels.
It must not substitute a different backend for a failed exporter.

The separate `minerva-login03-node.yml` fragment has one fixed static target,
not general HTTP-SD. It uses the verified login-02 service alias because the
physical login-03 address is not the approved public gateway listener. The
exact login-03 path matches only its own native exporter. Verify the selected
service's physical certificate identity and actual mTLS metrics response; a
service SAN alone does not prove physical identity. If another gateway cannot
provide that exact pinned route, the scrape fails rather than substituting its
own host. This dedicated telemetry is not another scheduler or compute-worker
observer. It must remain present even when general discovery is compute-only.
Do not put login-03 in both that fragment and the general node inventory: that
would produce duplicate scrapes even though the `job` labels differ. Retain pinned
`/nodes/<physical-node>/system/metrics` routes, mTLS, per-login certificates,
node-local runtime/PID files and fail-closed host verification.

`minerva-login01-node.yml` deliberately uses one fixed login-01 target and the
exact physical metrics path, not a shared HTTP-SD owner. Retain its discovery
and inventory after stopping its gateway/exporter so the failed target remains
visible as `up=0`. It never uses login-03 or a DGX backend as a substitute.
The general destination inventory therefore contains the eight DGX exporters,
while the two login hosts each retain their own separate fixed scrape.

The gateway's runtime inventory includes its local login route, so its own
physical NGINX can reach its own native exporter. Inventory carries the
validated `node_class=login` label, and the general `minerva-node` job drops
that class after HTTP-SD. `minerva-vllm` keeps its unchanged legacy/vLLM
filter. Consequently the raw discovery document can include the gateway's
local pinned route without duplicating that host in general DGX scraping.
Only the two fixed physical jobs collect login-host telemetry.

## One-time migration, then per-handover selection

The two compute jobs now live together in site state, not in the main YAML.
Before installing the new main file, stage the fragment for the **current**
discovery owner. For example, for physical login-03 serving the login-02 alias:

```sh
python3 scripts/minerva-monitoring.py bootstrap --origin minerva-login-02.minerva.alcf.anl.gov
make minerva-monitoring-check
```

Bootstrap is exclusive: never overwrite a selection during installation or
a routine FIRST release. The resulting `deploy/prometheus-scrape.d/minerva-compute.yml`
is ignored by git; back it up with site state. For a custom mount pass its
absolute path via `--directory` or export FIRST_PROMETHEUS_SCRAPE_DIR in the
operator shell as well as Compose. Bootstrap before direct Compose starts;
a missing fragment means absent jobs. Do not bootstrap into a live directory
while an automatic reload is possible. For the initial migration hold reloads,
preserve the main bind inode, stage both files, check the assembled configuration
with promtool and HUP only Prometheus. Undo both changes on failure. Test Dev
before production. Do not run a release-wide rollout for this change.

For every handover, after public destination validation use the gateway
`bin/login-rollout monitoring` workflow. Prepare identical vLLM and DGX
discovery on the new gateway before selecting it. Only one origin is scraped;
never add a second copy of the jobs. Keep the two fixed login jobs intact.
Require verified fresh samples for the same compute identities before
demoting old discovery. Transfer the scheduler separately, stopping the old
observer before enabling the new one; leave both host exporters enabled.
Recheck that only the selected physical login emits fresh scheduler samples.
Do not retire the source on missing evidence. An inference rollback requires
a corresponding monitoring reconciliation, not a change to the fixed jobs.

Old-client replacement evidence remains subject to FIRST PR438's 20-minute
forced-close limit and lack of centralized per-worker settlement proof. This
monitoring change neither drains streams nor provides that missing receipt.

## Monitoring rollback

Read current state before reversing anything. Produce a fresh reviewed plan
that restores discovery only to a currently healthy and certificate-verified
source gateway, with a current matching NGINX inventory and verified pinned
node routes. Reuse the exact `promtool` and single-Prometheus-reload procedure,
then repeat target identity, duplication and ingestion checks. Do not replay
an old catalog version, old manifest, historical `rollback` command, or stale
configuration. Do not change public model routing, Redis, registry leases,
compute jobs, or models' authorization as part of monitoring rollback.
