"""keep one live review per crawler_version

Revision ID: 415ac125164d
Revises: b7d41f2e9c03
Create Date: 2026-12-10 12:00:00.000000

"""

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "415ac125164d"
down_revision: str | Sequence[str] | None = "b7d41f2e9c03"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.drop_index(
        "ix_review_key_dataset_unique_not_deleted",
        table_name="review",
        sqlite_where=sa.text("deleted_at IS NULL"),
        postgresql_where=sa.text("deleted_at IS NULL"),
    )
    op.create_index(
        "ix_review_key_dataset_crawler_version_unique_not_deleted",
        "review",
        ["key", "dataset", "crawler_version"],
        unique=True,
        sqlite_where=sa.text("deleted_at IS NULL"),
        postgresql_where=sa.text("deleted_at IS NULL"),
    )

    op.drop_index(
        "ix_review_entity_unique_review_key_entity_id_dataset",
        table_name="review_entity",
    )
    op.add_column(
        "review_entity", sa.Column("crawler_version", sa.Integer(), nullable=True)
    )
    # Before this revision each key has exactly one live review, so its
    # crawler_version is the version of every link to that key.
    op.execute(
        """
        UPDATE review_entity SET crawler_version = (
            SELECT review.crawler_version FROM review
            WHERE review.key = review_entity.review_key
            AND review.dataset = review_entity.dataset
            AND review.deleted_at IS NULL
        )
        """
    )
    # A link without a live review has no version to take, and the review UI
    # only shows links next to a live review.
    op.execute("DELETE FROM review_entity WHERE crawler_version IS NULL")
    with op.batch_alter_table("review_entity") as batch_op:
        batch_op.alter_column(
            "crawler_version", existing_type=sa.Integer(), nullable=False
        )
    op.create_index(
        "ix_review_entity_unique_key_entity_dataset_version",
        "review_entity",
        ["review_key", "entity_id", "dataset", "crawler_version"],
        unique=True,
    )


def downgrade() -> None:
    """Downgrade schema.

    Fails if a key has live reviews or entity links for more than one
    crawler_version, because the older indexes allow only one.
    """
    op.drop_index(
        "ix_review_entity_unique_key_entity_dataset_version",
        table_name="review_entity",
    )
    with op.batch_alter_table("review_entity") as batch_op:
        batch_op.drop_column("crawler_version")
    op.create_index(
        "ix_review_entity_unique_review_key_entity_id_dataset",
        "review_entity",
        ["review_key", "entity_id", "dataset"],
        unique=True,
    )

    op.drop_index(
        "ix_review_key_dataset_crawler_version_unique_not_deleted",
        table_name="review",
        sqlite_where=sa.text("deleted_at IS NULL"),
        postgresql_where=sa.text("deleted_at IS NULL"),
    )
    op.create_index(
        "ix_review_key_dataset_unique_not_deleted",
        "review",
        ["key", "dataset"],
        unique=True,
        sqlite_where=sa.text("deleted_at IS NULL"),
        postgresql_where=sa.text("deleted_at IS NULL"),
    )
