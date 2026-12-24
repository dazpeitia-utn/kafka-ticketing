"""Accounts with a role.

``orders.user_id`` has no foreign key to this table, because guests are not stored.
"""

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE users (
            id            uuid PRIMARY KEY,
            email         text NOT NULL,
            password_hash text NOT NULL,
            role          text NOT NULL,
            version       bigint NOT NULL DEFAULT 1,
            created_at    timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT uq_users_email UNIQUE (email),
            CONSTRAINT ck_users_role CHECK (role IN ('BUYER', 'OPERATOR', 'ORGANIZER'))
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE users")
