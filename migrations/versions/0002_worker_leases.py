"""Track scheduled job attempts and index running leases."""

import sqlalchemy as sa
from alembic import op

revision = "0002_worker_leases"
down_revision = "0001_jobs_outbox"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "jobs",
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )
    op.create_index(
        "ix_jobs_expired_leases", "jobs", ["lease_expires_at", "id"],
        postgresql_where=sa.text("status = 'running'"),
    )


def downgrade() -> None:
    op.drop_index("ix_jobs_expired_leases", table_name="jobs")
    op.drop_column("jobs", "next_attempt_at")
