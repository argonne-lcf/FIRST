"""app database roles

Least-privilege login roles for the two services, so neither connects as the
owner (in prod, the image's superuser):

- first_apiserver: SELECT only. The internet-facing apiserver never writes.
- first_controller: reads and writes rows (and uses sequences); no DDL, and no
  writes to alembic_version.

Migrations keep running as the owner. Default privileges extend the grants to
the tables later migrations create. The roles get no password here: they cannot
log in until `python -m first_gateway.database.roles` sets one from each
service's FIRST_DB_URL (docs/deployment/database.md).

Revision ID: a46463248669
Revises: 7ad428ca4cc1
Create Date: 2026-12-15 16:02:44.152113
"""

from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = "a46463248669"
down_revision: Union[str, None] = "7ad428ca4cc1"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

SCHEMA = "first"
APISERVER = "first_apiserver"
CONTROLLER = "first_controller"


def upgrade() -> None:
    # Roles are cluster-wide: another database on this server (a test clone, a
    # scratch database) may have created them already.
    for role in (APISERVER, CONTROLLER):
        op.execute(
            f"""
            DO $$
            BEGIN
                CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
                    NOINHERIT NOREPLICATION NOBYPASSRLS;
            EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL;
            END $$
            """
        )

    op.execute(f"GRANT USAGE ON SCHEMA {SCHEMA} TO {APISERVER}, {CONTROLLER}")

    op.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {SCHEMA} TO {APISERVER}")
    op.execute(
        f"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA {SCHEMA} "
        f"TO {CONTROLLER}"
    )
    op.execute(
        f"GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA {SCHEMA} "
        f"TO {CONTROLLER}"
    )
    # The migration state is the owner's alone.
    op.execute(
        f"REVOKE INSERT, UPDATE, DELETE ON {SCHEMA}.alembic_version FROM {CONTROLLER}"
    )

    # Tables and sequences that later migrations create (as this same owner).
    op.execute(
        f"ALTER DEFAULT PRIVILEGES IN SCHEMA {SCHEMA} "
        f"GRANT SELECT ON TABLES TO {APISERVER}"
    )
    op.execute(
        f"ALTER DEFAULT PRIVILEGES IN SCHEMA {SCHEMA} "
        f"GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO {CONTROLLER}"
    )
    op.execute(
        f"ALTER DEFAULT PRIVILEGES IN SCHEMA {SCHEMA} "
        f"GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO {CONTROLLER}"
    )


def downgrade() -> None:
    op.execute(
        f"ALTER DEFAULT PRIVILEGES IN SCHEMA {SCHEMA} "
        f"REVOKE ALL ON SEQUENCES FROM {CONTROLLER}"
    )
    op.execute(
        f"ALTER DEFAULT PRIVILEGES IN SCHEMA {SCHEMA} "
        f"REVOKE ALL ON TABLES FROM {APISERVER}, {CONTROLLER}"
    )
    op.execute(
        f"REVOKE ALL ON ALL SEQUENCES IN SCHEMA {SCHEMA} FROM {APISERVER}, {CONTROLLER}"
    )
    op.execute(
        f"REVOKE ALL ON ALL TABLES IN SCHEMA {SCHEMA} FROM {APISERVER}, {CONTROLLER}"
    )
    op.execute(f"REVOKE ALL ON SCHEMA {SCHEMA} FROM {APISERVER}, {CONTROLLER}")
    # Dropped only if no other database still grants them anything.
    for role in (APISERVER, CONTROLLER):
        op.execute(
            f"""
            DO $$
            BEGIN
                DROP ROLE IF EXISTS {role};
            EXCEPTION WHEN dependent_objects_still_exist THEN NULL;
            END $$
            """
        )
