"""add externally-managed upstream affinity policy

Revision ID: a914c9fc2169
Revises: 7ad428ca4cc1
Create Date: 2026-12-14 04:45:00
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "a914c9fc2169"
down_revision: Union[str, None] = "7ad428ca4cc1"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "static_deployment",
        sa.Column("upstream_affinity", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        schema="first",
    )


def downgrade() -> None:
    op.drop_column("static_deployment", "upstream_affinity", schema="first")
