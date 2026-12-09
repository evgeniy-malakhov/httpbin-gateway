import sqlalchemy as sa
from alembic import op

revision = "0001_request_journal"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "logged_requests",
        sa.Column(
            "id", sa.BigInteger().with_variant(sa.Integer, "sqlite"), primary_key=True
        ),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
    )
    op.create_index(
        "ix_logged_requests_recent",
        "logged_requests",
        [sa.text("created_at DESC"), sa.text("id DESC")],
    )
    op.create_table(
        "request_parameters",
        sa.Column(
            "request_id",
            sa.BigInteger().with_variant(sa.Integer, "sqlite"),
            sa.ForeignKey("logged_requests.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("position", sa.Integer(), primary_key=True),
        sa.Column("key", sa.LargeBinary(), nullable=False),
        sa.Column("value", sa.LargeBinary(), nullable=False),
    )


def downgrade() -> None:
    op.drop_table("request_parameters")
    op.drop_index("ix_logged_requests_recent", table_name="logged_requests")
    op.drop_table("logged_requests")
