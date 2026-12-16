#!/usr/bin/env bash
# Run a command with the database URLs that need the owner's privileges:
#
#   FIRST_DB_URL             the owner (migrations), from .env.secret.migration
#   FIRST_APISERVER_DB_URL   FIRST_DB_URL in .env.secret.gateway
#   FIRST_CONTROLLER_DB_URL  FIRST_DB_URL in .env.secret.controller
#
# They are exported to the command only, so pass them into a container by name
# (`docker compose run -e FIRST_DB_URL ...`): their values never appear on a
# command line. Used by `make migrate`, `make db-roles` and prod-rollout.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

# dotenv_value FILE NAME: NAME's value in FILE, without surrounding quotes.
dotenv_value() {
	local value
	value=$(sed -n "s/^[[:space:]]*$2[[:space:]]*=[[:space:]]*//p" "$1" | tail -n1)
	value=${value%"${value##*[![:space:]]}"}
	if [[ $value == \"*\" || $value == \'*\' ]]; then
		value=${value#?}
		value=${value%?}
	fi
	[[ -n $value ]] || {
		echo "ERROR: $2 is not set in $1" >&2
		return 1
	}
	printf '%s' "$value"
}

[[ -f .env.secret.migration ]] || {
	echo "ERROR: .env.secret.migration is missing (see .env.migration.example)" >&2
	exit 1
}
FIRST_DB_URL=$(dotenv_value .env.secret.migration FIRST_DB_URL)
export FIRST_DB_URL
if [[ -f .env.secret.gateway ]]; then
	FIRST_APISERVER_DB_URL=$(dotenv_value .env.secret.gateway FIRST_DB_URL)
	export FIRST_APISERVER_DB_URL
fi
if [[ -f .env.secret.controller ]]; then
	FIRST_CONTROLLER_DB_URL=$(dotenv_value .env.secret.controller FIRST_DB_URL)
	export FIRST_CONTROLLER_DB_URL
fi
exec "$@"
