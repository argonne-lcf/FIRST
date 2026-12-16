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

Once this configuration is deployed, an ordinary handover between already
inventoried gateways does not require another FIRST repository change. The
general jobs retain the stable, verified login-02 service origin, while each
physical login keeps its own fixed target. Adding or retiring a physical
gateway still requires a reviewed inventory/config change: deleting its fixed
target would hide the failed scrape instead of preserving `up=0`, and an alias
must never substitute a different physical host's metrics.

`scheduler_observer` is a different, startup-scoped native-collector role.
Keep exactly one scheduler-wide observer. Disable the outgoing observer with
its verified lifecycle configuration, transfer ownership with a freshly
reviewed destination configuration, and verify a fresh successful bounded
query before retiring the source gateway. A failed qstat result is not zero
jobs. Do not approximate this with an inventory or Prometheus relabel change.

## Reviewed promotion

1. Refresh real state and preserve sanitized baseline targets and identities.
   The previous baseline was six vLLM targets, eight DGX exporters, and one
   login exporter. Preserve an intentionally unavailable target as `up=0`.
2. Qualify the destination NGINX's full discovery and fixed node metrics
   routes, including all expected DGX targets, before changing FIRST.
3. Verify the reviewed node-only fragment and an atomic full-discovery
   configuration with `promtool`, then actual FIRST Dev HTTP-SD and ingestion.
   Confirm all vLLM and DGX identities are retained, there is one copy of each,
   and unrelated API workers, clusters and targets are unchanged.
4. Promote only the reviewed current files. When Prometheus individually
   bind-mounts a config file, write reviewed contents into that existing inode
   (plain `cp` to the existing file, not an atomic rename or `install`). Only
   new files in the bind-mounted fragment directory may be created normally;
   they must be readable by the Prometheus process. Recheck file hashes and
   running configuration, run `promtool check config`, and SIGHUP only the
   verified Prometheus process/container. Do not recreate the FIRST API
   workers, run migrations, or run a release-wide rollout for this fragment.
5. Verify fresh HTTP-SD and `up` samples. Merely publishing a file does not
   prove ingestion. Do not claim a monitoring gap is absent from file checks.

With the intended login-03 destination, the normal settled topology has six
vLLM targets and ten node targets: eight DGX, login-01, and the separate
login-03 exporter. Counts and health must come from a fresh inventory; preserve
any intentionally unavailable pre-existing target rather than deleting it to
make results healthy. The eventual login-01 exporter/gateway stop must leave
its inventory target failed as `up=0`, with no substitute host.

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
