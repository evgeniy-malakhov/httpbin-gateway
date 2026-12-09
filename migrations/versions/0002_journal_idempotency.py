import sqlalchemy as sa
from alembic import op

revision = "0002_journal_idempotency"
down_revision = "0001_request_journal"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("logged_requests", sa.Column("key_hash", sa.LargeBinary()))
    op.add_column("logged_requests", sa.Column("query_hash", sa.LargeBinary()))
    op.create_index(
        "uq_logged_requests_key_hash", "logged_requests", ["key_hash"], unique=True
    )


def downgrade() -> None:
    op.drop_index("uq_logged_requests_key_hash", table_name="logged_requests")
    op.drop_column("logged_requests", "query_hash")
    op.drop_column("logged_requests", "key_hash")
