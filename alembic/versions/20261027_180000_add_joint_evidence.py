"""Persist versioned joint evidence without enrolling historical tasks."""
import sqlalchemy as sa
from alembic import op

revision = "20261027_180000"
down_revision = "20260413_170000"
branch_labels = None
depends_on = None


def upgrade():
    columns = {c["name"] for c in sa.inspect(op.get_bind()).get_columns("media_tasks")}
    if "evidence_state" not in columns:
        op.add_column("media_tasks", sa.Column("evidence_state", sa.Text(), nullable=True))


def downgrade():
    op.drop_column("media_tasks", "evidence_state")
