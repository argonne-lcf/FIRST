"""
The services' database roles (the app database roles migration) and
`first_gateway.database.roles`, which sets their passwords.
"""

import os
from pathlib import Path
from typing import Any

import psycopg
import pytest
import yaml
from sqlalchemy import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from first_gateway.database.models import Base
from first_gateway.database.roles import role_passwords, set_role_passwords

SCHEMA = "first"
DEV_COMPOSE = Path(__file__).parents[1] / "deploy" / "compose.dev.yaml"


@pytest.fixture
def db_url(db: async_sessionmaker[AsyncSession]) -> str:
    """A fresh database migrated to head (see the `db` fixture), as the owner."""
    return os.environ["FIRST_DB_URL"]


def _connect(url: str, **overrides: Any) -> psycopg.Connection:
    u = make_url(url).set(**overrides)
    return psycopg.connect(
        host=u.host,
        port=u.port,
        dbname=u.database,
        user=u.username,
        password=u.password,
        autocommit=True,
    )


def _privileges(conn: psycopg.Connection, role: str, table: str) -> set[str]:
    return {
        priv
        for priv in ("SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE")
        if conn.execute(
            "SELECT has_table_privilege(%s, %s, %s)", (role, f"{SCHEMA}.{table}", priv)
        ).fetchone()[0]  # type: ignore[index]
    }


def test_every_table_is_granted(db_url: str) -> None:
    tables = [t.name for t in Base.metadata.sorted_tables]
    assert tables
    with _connect(db_url) as conn:
        for table in tables:
            assert _privileges(conn, "first_apiserver", table) == {"SELECT"}, table
            assert _privileges(conn, "first_controller", table) == {
                "SELECT",
                "INSERT",
                "UPDATE",
                "DELETE",
            }, table
        assert _privileges(conn, "first_controller", "alembic_version") == {"SELECT"}
        assert _privileges(conn, "first_apiserver", "alembic_version") == {"SELECT"}


def test_roles_have_no_special_attributes(db_url: str) -> None:
    with _connect(db_url) as conn:
        rows = conn.execute(
            "SELECT rolname, rolsuper, rolcreatedb, rolcreaterole, rolreplication, "
            "rolbypassrls FROM pg_roles WHERE rolname IN "
            "('first_apiserver', 'first_controller') ORDER BY rolname"
        ).fetchall()
    assert rows == [
        ("first_apiserver", False, False, False, False, False),
        ("first_controller", False, False, False, False, False),
    ]


def test_later_tables_get_the_same_grants(db_url: str) -> None:
    """Tables a later migration creates (as the owner) need no grant of their own."""
    with _connect(db_url) as conn:
        conn.execute(f"CREATE TABLE {SCHEMA}.later_table (id serial PRIMARY KEY)")
        assert _privileges(conn, "first_apiserver", "later_table") == {"SELECT"}
        assert _privileges(conn, "first_controller", "later_table") == {
            "SELECT",
            "INSERT",
            "UPDATE",
            "DELETE",
        }
        assert conn.execute(
            "SELECT has_sequence_privilege('first_controller', "
            f"'{SCHEMA}.later_table_id_seq', 'USAGE')"
        ).fetchone() == (True,)


def test_roles_cannot_change_the_schema(db_url: str) -> None:
    with _connect(db_url) as conn:
        for role in ("first_apiserver", "first_controller"):
            assert conn.execute(
                "SELECT has_schema_privilege(%s, %s, 'CREATE')", (role, SCHEMA)
            ).fetchone() == (False,)


def _dev_passwords() -> dict[str, str]:
    """The role passwords the dev stack uses (compose.dev.yaml). The tests set
    the same ones, so running them against the dev Postgres changes nothing."""
    dev = yaml.safe_load(DEV_COMPOSE.read_text())
    urls = {
        "first_apiserver": dev["services"]["inference-gateway"]["environment"][
            "FIRST_DB_URL"
        ],
        "first_controller": dev["services"]["controller-manager"]["environment"][
            "FIRST_DB_URL"
        ],
    }
    for role, url in urls.items():
        assert make_url(url).username == role
    return {role: str(make_url(url).password) for role, url in urls.items()}


def test_set_role_passwords_lets_each_role_log_in(db_url: str) -> None:
    passwords = _dev_passwords()
    set_role_passwords(db_url, passwords)

    apiserver = _connect(
        db_url, username="first_apiserver", password=passwords["first_apiserver"]
    )
    with apiserver as conn:
        assert conn.execute(f"SELECT count(*) FROM {SCHEMA}.model").fetchone() == (0,)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(
                f"INSERT INTO {SCHEMA}.access_group (name, allowed_groups, "
                "allowed_domains) VALUES ('x', '{}', '{}')"
            )

    controller = _connect(
        db_url, username="first_controller", password=passwords["first_controller"]
    )
    with controller as conn:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(f"CREATE TABLE {SCHEMA}.nope (id int)")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            conn.execute(f"DELETE FROM {SCHEMA}.alembic_version")


def _env(**urls: str) -> dict[str, str]:
    owner = "postgresql+psycopg://first_gateway:o@postgres:5432/first_gateway"
    return {
        "FIRST_DB_URL": owner,
        "FIRST_APISERVER_DB_URL": owner.replace("first_gateway:o", "first_apiserver:a"),
        "FIRST_CONTROLLER_DB_URL": owner.replace(
            "first_gateway:o", "first_controller:c"
        ),
        **urls,
    }


def test_role_passwords_come_from_each_service_url() -> None:
    assert role_passwords(_env()) == {"first_apiserver": "a", "first_controller": "c"}


@pytest.mark.parametrize(
    "var,url,error",
    [
        # A slip that would reset the owner's (or the other role's) password.
        (
            "FIRST_APISERVER_DB_URL",
            "postgresql+psycopg://first_gateway:x@postgres:5432/first_gateway",
            "must connect as first_apiserver",
        ),
        (
            "FIRST_CONTROLLER_DB_URL",
            "postgresql+psycopg://first_apiserver:x@postgres:5432/first_gateway",
            "must connect as first_controller",
        ),
        (
            "FIRST_APISERVER_DB_URL",
            "postgresql+psycopg://first_apiserver@postgres:5432/first_gateway",
            "has no password",
        ),
        (
            "FIRST_CONTROLLER_DB_URL",
            "postgresql+psycopg://first_controller:c@postgres:5432/other",
            "another database",
        ),
    ],
)
def test_role_passwords_refuses_a_wrong_url(var: str, url: str, error: str) -> None:
    with pytest.raises(ValueError, match=error):
        role_passwords(_env(**{var: url}))
