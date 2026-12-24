"""Index the orders in review, so operators can list them without reading the whole table."""

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE INDEX ix_orders_in_review ON orders (updated_at) WHERE status = 'PAYMENT_REVIEW'
        """
    )


def downgrade() -> None:
    op.execute("DROP INDEX ix_orders_in_review")
