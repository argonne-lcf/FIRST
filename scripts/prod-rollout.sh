#!/usr/bin/env bash
# Roll out a new inference-gateway image with no downtime. Run on the prod
# host, from a terminal: it uses sudo for nginx, and may ask about migrations.
#
#   make prod-rollout          build, start new replicas, switch nginx, retire old
#   make prod-rollout-finish   pick up after an interrupted rollout
#
# Replicas publish one port each, from 7001 or from 7101 up. A rollout starts the
# new ones on the idle block, points nginx at them, then drains and removes the
# old ones. The range nginx serves (SERVERS_FILE) is the source of truth:
# GATEWAY_PORTS in .env follows it, and all other gateway containers get retired.
#
# To change the number of replicas, edit deploy.replicas in deploy/compose.yaml
# and roll out. Old and new counts may differ.
#
# Old containers are removed only once Vector has read their logs to the end,
# because removing a container deletes its log files.
#
# One-time host setup: docs/deployment/docker.md, "Rolling out the gateway".
set -euo pipefail
cd "$(dirname "$0")/.."

SERVICE=inference-gateway
BLOCK_A=7001 # first port of each block
BLOCK_B=7101
SERVERS_FILE=/etc/nginx/first-gateway-servers.conf
HEALTH_TIMEOUT=${HEALTH_TIMEOUT:-120}  # new replicas must be healthy by then
DRAIN_TIMEOUT=${DRAIN_TIMEOUT:-900}    # then requests still running are cut off
LOGS_TIMEOUT=${LOGS_TIMEOUT:-600}      # then old containers are kept, stopped

log() { echo "[$(date +%T)] $*"; }
die() {
	echo "ERROR: $*" >&2
	exit 1
}

# wait_for SECONDS COMMAND...: retry until it succeeds or time runs out.
wait_for() {
	local deadline=$((SECONDS + $1))
	shift
	until "$@"; do
		((SECONDS < deadline)) || return 1
		sleep 2
	done
}

# --- State --------------------------------------------------------------------

# A range is "7001-7004", or just "7001" for one port (Docker's own notation).
first_port() { echo "${1%-*}"; }
last_port() { echo "${1#*-}"; }
ports_in() { seq "$(first_port "$1")" "$(last_port "$1")"; }

serving_range() {
	local ports range
	ports=$(sed -nE 's/^ *server 127\.0\.0\.1:([0-9]+) .*/\1/p' "$SERVERS_FILE")
	[[ -n $ports ]] || die "$SERVERS_FILE lists no servers"
	range=$(head -n1 <<<"$ports")
	[[ $ports == "$range" ]] || range+=-$(tail -n1 <<<"$ports")
	[[ $ports == "$(ports_in "$range")" ]] || die "$SERVERS_FILE is not a run of consecutive ports"
	echo "$range"
}

# deploy.replicas, as Compose sees it.
wanted_replicas() {
	docker compose config "$SERVICE" | awk '$1 == "replicas:" { print $2 }'
}

# wanted_range LIVE: where new replicas go, in the block LIVE is not in.
wanted_range() {
	local replicas start=$BLOCK_A
	replicas=$(wanted_replicas)
	[[ $replicas =~ ^[1-9][0-9]?$ ]] || die "deploy.replicas of $SERVICE must be 1-99, not '$replicas'"
	(($(first_port "$1") >= BLOCK_B)) || start=$BLOCK_B
	((replicas == 1)) && echo "$start" || echo "$start-$((start + replicas - 1))"
}

# "ID RANGE" of every gateway container, stopped ones included.
gateway_containers() {
	local ids
	ids=$(docker compose ps -aq "$SERVICE")
	[[ -n $ids ]] || return 0
	# shellcheck disable=SC2086
	docker inspect -f '{{.Id}} {{(index (index .HostConfig.PortBindings "7000/tcp") 0).HostPort}}' $ids
}

containers_on() { gateway_containers | awk -v range="$1" '$2 == range { print $1 }'; }
containers_off() { gateway_containers | awk -v range="$1" '$2 != range { print $1 }'; }

save_range() { # GATEWAY_PORTS in .env, for every later `docker compose` command
	local rest
	rest=$(grep -v '^GATEWAY_PORTS=' .env || true)
	cp -p .env .env.tmp # then rename, so a crash can't leave half a file
	printf '%s\nGATEWAY_PORTS=%s\n' "$rest" "$1" >.env.tmp
	mv .env.tmp .env
}

# --- nginx --------------------------------------------------------------------

write_servers() {
	local port
	{
		echo "# Written by scripts/prod-rollout.sh: the gateway replicas in service."
		for port in $(ports_in "$1"); do
			echo "server 127.0.0.1:$port max_fails=3 fail_timeout=5s;"
		done
	} | sudo tee "$SERVERS_FILE.tmp" >/dev/null
	sudo chmod 644 "$SERVERS_FILE.tmp"
	sudo mv "$SERVERS_FILE.tmp" "$SERVERS_FILE" # a crash can't leave half a file
}

# check_nginx OLD NEW: if nginx ignored SERVERS_FILE, or also had the ports
# written elsewhere, the switch would do nothing and we would then stop the
# replicas still in use.
check_nginx() {
	local config range named
	config=$(sudo nginx -T 2>/dev/null) || die "nginx -t fails; fix that first"
	grep -qF "# configuration file $SERVERS_FILE:" <<<"$config" ||
		die "nginx does not include $SERVERS_FILE (see docs/deployment/docker.md)"
	for range in "$@"; do
		named+=$(grep -v '^ *#' <<<"$config" | grep -oE ':[0-9]+\b' | tr -d : |
			awk -v a="$(first_port "$range")" -v b="$(last_port "$range")" '$1 >= a && $1 <= b { print $1 " " }')
	done
	(($(wc -w <<<"$named") == $(ports_in "$1" | wc -l))) ||
		die "nginx names gateway ports outside $SERVERS_FILE; remove them"
}

# Host nginx workers that accept requests (not ones finishing their last).
# By parent, as nginx in a container shows up in the host's process list too.
nginx_workers() {
	pgrep -P "$(systemctl show -p MainPID --value nginx)" -f 'worker process *$' | sort
}

workers_replaced() {
	local now
	now=$(nginx_workers) && [[ -z $(comm -12 <(echo "$1") <(echo "$now")) ]]
}

# A reload returns before it takes effect, and nginx keeps its old workers if it
# fails, so wait to see new ones.
reload_nginx() {
	local before
	sudo nginx -t -q || return 1
	before=$(nginx_workers) || return 1
	sudo systemctl reload nginx || return 1
	wait_for 30 workers_replaced "$before"
}

# --- Steps --------------------------------------------------------------------

range_healthy() {
	local port
	for port in $(ports_in "$1"); do
		curl -fsS -o /dev/null --max-time 3 "http://127.0.0.1:$port/health" 2>/dev/null || return 1
	done
}

# nginx's old workers close idle connections at the reload, so any that are left
# carry a request.
connections() { # RANGE...
	local range open total=0
	for range in "$@"; do
		open=$(ss -Htn state established "dst 127.0.0.1 and dport >= :$(first_port "$range") \
			and dport <= :$(last_port "$range")" | wc -l) || return 1
		((total += open)) || true
	done
	echo "$total"
}

drained() {
	local open
	open=$(connections "$@") || return 1 # a failed count is not "none left"
	((open == 0)) || {
		((SECONDS % 30 < 2)) && log "  $open request(s) still running"
		return 1
	}
}

# Vector has read each log file of these containers (rotated ones too) to its
# last byte. It records a position only once its sinks hold the lines on disk.
logs_shipped() {
	# shellcheck disable=SC2016
	docker compose exec -T vector sh -c '
		for id; do
			for file in /var/lib/docker/containers/$id/*-json.log*; do
				size=$(stat -c %s "$file") || exit 1
				[ "$size" = 0 ] ||
					grep -Eq "\"position\": ?$size[,}]" /var/lib/vector/v2_docker/checkpoints.json ||
					exit 1
			done
		done' sh "$@" </dev/null 2>/dev/null
}

# Drain, stop and remove every gateway container except those on the range given,
# which must be the one nginx serves.
retire_all_but() {
	local found ids ranges
	found=$(containers_off "$1")
	[[ -n $found ]] || return 0
	mapfile -t ids <<<"$found"
	found=$(gateway_containers | awk -v range="$1" '$2 != range { print $2 }' | sort -u)
	mapfile -t ranges <<<"$found"

	log "Draining ports ${ranges[*]} (up to ${DRAIN_TIMEOUT}s)"
	wait_for "$DRAIN_TIMEOUT" drained "${ranges[@]}" ||
		log "WARNING: cutting off $(connections "${ranges[@]}") request(s) still running"

	log "Stopping ${#ids[@]} container(s)"
	docker stop -t 30 "${ids[@]}" >/dev/null

	log "Waiting for Vector to finish their logs"
	wait_for "$LOGS_TIMEOUT" logs_shipped "${ids[@]}" || die "Vector has not read all their logs.
The containers are stopped but kept, and the gateway is serving normally.
Check 'docker compose logs vector', then run 'make prod-rollout-finish'.
Until then do not run 'docker compose up' or 'down': they would delete the logs."
	docker rm "${ids[@]}" >/dev/null
	log "Removed"
}

# Make .env, the image tag and the containers agree with what nginx serves.
finish() {
	local range=$1 plan serving
	save_range "$range"
	serving=$(containers_on "$range")
	serving=${serving%%$'\n'*}
	docker tag "$(docker inspect -f '{{.Image}}' "$serving")" \
		"$(docker inspect -f '{{.Config.Image}}' "$serving")"
	retire_all_but "$range"

	# Compose must now see the stack as up to date: every container "Running", none
	# to create, recreate, start, stop or remove.
	plan=$(env -u GATEWAY_PORTS docker compose up -d --dry-run --no-deps "$SERVICE" 2>&1) ||
		die "docker compose up --dry-run failed: $plan"
	if awk '/^ *Container / && !/ Running *$/ { found = 1 } END { exit !found }' <<<"$plan"; then
		die "the gateway is serving on $range, but 'docker compose up' would change it:
$plan
If you changed its configuration or replica count, run 'make prod-rollout'."
	fi
	log "Done: serving on ports $range"
}

# Any exit before the switch: nothing has changed for users, so put it all back.
undo() {
	trap - EXIT
	log "Rollout aborted; the current replicas keep serving. Cleaning up."
	docker tag "$image:previous" "$image:latest"
	retire_all_but "$old"
	exit 1
}

migrate_if_needed() {
	local alembic answer
	alembic=(docker compose run --rm -T --no-deps "$SERVICE" .venv/bin/alembic
		-c packages/gateway/first_gateway/database/alembic.ini)
	"${alembic[@]}" current --check-heads </dev/null && return
	echo
	echo "The database is not at the new image's latest revision (or the check failed, above)."
	echo "The current replicas keep running during a migration, so it must not break them."
	read -rp "[m]igrate now, [s]kip (rolling back to older code), or [a]bort? " answer
	case $answer in
	m) "${alembic[@]}" upgrade head </dev/null ;;
	s) ;;
	*) die "aborted" ;;
	esac
}

# --- Main ---------------------------------------------------------------------

exec 9<"$0"
flock -n 9 || die "another rollout is running"
[[ -f .env && -f $SERVERS_FILE ]] || die "needs .env and $SERVERS_FILE (see docs/deployment/docker.md)"
sudo -v
old=$(serving_range)
new=$(wanted_range "$old")
check_nginx "$old" "$new"

case ${1:-} in
--finish)
	range_healthy "$old" || die "replicas on $old, which nginx should serve, are not all healthy"
	reload_nginx || die "nginx did not reload; nothing was stopped"
	finish "$old"
	exit
	;;
"") ;;
*) die "usage: $0 [--finish]" ;;
esac

current=$(containers_on "$old")
[[ -n $current ]] || die "no replicas on $old; start the stack with 'docker compose up -d'"
[[ -z $(containers_off "$old") ]] || die "an earlier rollout is unfinished; run 'make prod-rollout-finish'"

first=${current%%$'\n'*}
image=$(docker inspect -f '{{.Config.Image}}' "$first")
image=${image%:latest}
docker tag "$(docker inspect -f '{{.Image}}' "$first")" "$image:previous"
trap undo EXIT

log "Building $image"
docker compose build "$SERVICE"
migrate_if_needed

replicas=$(ports_in "$new" | wc -l)
log "Starting $replicas new replica(s) on ports $new, next to $(wc -l <<<"$current") on $old"
GATEWAY_PORTS=$new docker compose up -d --no-build --no-deps --no-recreate \
	--scale "$SERVICE=$(($(wc -l <<<"$current") + replicas))" "$SERVICE"
wait_for "$HEALTH_TIMEOUT" range_healthy "$new" || {
	for id in $(containers_on "$new"); do docker logs --tail 20 "$id"; done
	die "new replicas not healthy after ${HEALTH_TIMEOUT}s; their last log lines are above"
}

log "Switching nginx to ports $new"
trap - EXIT # from here on, --finish completes an interrupted rollout
write_servers "$new"
reload_nginx || {
	write_servers "$old"
	sudo systemctl reload nginx || true
	docker tag "$image:previous" "$image:latest"
	die "nginx did not take the new config, so it was put back. Both sets of replicas
are running. Check nginx, then run 'make prod-rollout-finish' to remove the new ones."
}
finish "$new"
