"""
Set the passwords of the services' database roles (the app database roles
migration), as the owner.

    python -m first_gateway.database.roles

Reads, from the environment:

    FIRST_DB_URL             the owner, who runs migrations and this
    FIRST_APISERVER_DB_URL   the apiserver's FIRST_DB_URL (user first_apiserver)
    FIRST_CONTROLLER_DB_URL  controller-manager's FIRST_DB_URL (user first_controller)

Each service's URL stays the one source of its password: this copies it into
Postgres. Idempotent; run it again after changing a password. In prod use
`make db-roles` (docs/admin-guide.md, "Database roles").
"""

import os
import sys

import psycopg
from psycopg import sql
from sqlalchemy.engine import URL, make_url

# Role name -> the environment variable holding that service's database URL.
ROLE_URL_VARS = {
    "first_apiserver": "FIRST_APISERVER_DB_URL",
    "first_controller": "FIRST_CONTROLLER_DB_URL",
}


def role_passwords(environ: dict[str, str]) -> dict[str, str]:
    """
    The password for each role, from its service's URL. Refuses a URL for the
    wrong user, so a copy-paste slip cannot reset another role's password.
    """
    owner = make_url(environ["FIRST_DB_URL"])
    passwords: dict[str, str] = {}
    for role, var in ROLE_URL_VARS.items():
        url = make_url(environ[var])
        if url.username != role:
            raise ValueError(f"{var} must connect as {role}, not {url.username!r}")
        if not url.password:
            raise ValueError(f"{var} has no password")
        if (url.host, url.port, url.database) != (
            owner.host,
            owner.port,
            owner.database,
        ):
            raise ValueError(f"{var} names another database than FIRST_DB_URL")
        passwords[role] = str(url.password)
    return passwords


def _connect(url: URL) -> psycopg.Connection:
    return psycopg.connect(
        host=url.host,
        port=url.port,
        dbname=url.database,
        user=url.username,
        password=url.password,
        autocommit=True,
    )


def set_role_passwords(owner_url: str, passwords: dict[str, str]) -> None:
    with _connect(make_url(owner_url)) as conn:
        for role, password in passwords.items():
            # ALTER ROLE takes no bind parameters; Literal quotes the value.
            # Postgres stores its SCRAM verifier (password_encryption).
            conn.execute(
                sql.SQL("ALTER ROLE {} WITH LOGIN PASSWORD {}").format(
                    sql.Identifier(role), sql.Literal(password)
                )
            )


def main() -> None:
    env = dict(os.environ)
    try:
        passwords = role_passwords(env)
    except KeyError as e:
        sys.exit(f"{e.args[0]} is not set")
    except ValueError as e:
        sys.exit(str(e))
    set_role_passwords(env["FIRST_DB_URL"], passwords)
    print(f"Set the passwords of {', '.join(passwords)}.")


if __name__ == "__main__":
    main()
