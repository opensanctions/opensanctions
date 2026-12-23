from sqlalchemy import (
    Table,
    Column,
    Integer,
    DateTime,
    Unicode,
    Boolean,
    JSON,
    Index,
    MetaData,
    text,
)
from nomenklatura.db import make_statement_table

meta = MetaData()

KEY_LEN = 255
VALUE_LEN = 65535
LARGE_VALUE_LEN = 1024 * 1024

position_table = Table(
    "position",
    meta,
    Column("id", Integer, primary_key=True),
    Column("entity_id", Unicode(KEY_LEN), nullable=False, index=True),
    Column("caption", Unicode(VALUE_LEN), nullable=False),
    # SQLite doesn't support arrays so we use JSON
    Column("countries", JSON, nullable=False),
    Column("subnational_areas", JSON, nullable=True),
    Column("is_pep", Boolean, nullable=True),
    Column("topics", JSON, nullable=False),
    Column("dataset", Unicode(VALUE_LEN), nullable=False),
    Column("created_at", DateTime, nullable=False),
    # The last crawler run that categorised the position.
    Column("last_seen", DateTime, nullable=True),
    # Should not be null when edited by a user, only for instances created by a crawler.
    Column("modified_at", DateTime, nullable=True),
    Column("modified_by", Unicode(KEY_LEN), nullable=True),
    Column("deleted_at", DateTime, nullable=True, index=True),  # Index for filtering
)
# Nomenklatura's table: kept off ``meta`` (the Alembic target) so the
# migrations don't manage it; created where it is written.
statement_table = make_statement_table(MetaData())


program_table = Table(
    "program",
    meta,
    Column("id", Integer, primary_key=True),
    Column("key", Unicode(KEY_LEN), nullable=False, unique=True),
    Column("title", Unicode(VALUE_LEN), nullable=True),
    Column("url", Unicode(VALUE_LEN), nullable=True),
)


observation_table = Table(
    "observation",
    meta,
    Column("id", Integer, primary_key=True),
    Column("dataset", Unicode(KEY_LEN), nullable=False),
    # The authority-issued designation ID, never the FtM entity ID. The row with
    # an empty key marks the dataset's baseline, and must never be deleted.
    Column("key", Unicode(KEY_LEN), nullable=False),
    # "" when only the key is observed: NULLs never conflict in a unique index.
    Column("checksum", Unicode(KEY_LEN), nullable=False),
    Column("first_seen", DateTime, nullable=False),
    Column("last_seen", DateTime, nullable=False),
    Index(
        "ix_observation_dataset_key_checksum",
        "dataset",
        "key",
        "checksum",
        unique=True,
    ),
)


review_table = Table(
    "review",
    meta,
    Column("id", Integer, primary_key=True),
    Column("key", Unicode(KEY_LEN), nullable=False, index=True),
    Column("dataset", Unicode(KEY_LEN), nullable=False, index=True),
    Column("extraction_schema", JSON, nullable=False),
    Column("source_value", Unicode(LARGE_VALUE_LEN), nullable=True),
    Column("source_mime_type", Unicode(VALUE_LEN), nullable=True),
    Column("source_label", Unicode(VALUE_LEN), nullable=True),
    Column("source_url", Unicode(VALUE_LEN), nullable=True),
    Column("accepted", Boolean, nullable=False, index=True),
    Column("crawler_version", Integer, nullable=False),
    Column("original_extraction", JSON, nullable=False),
    Column("origin", Unicode(VALUE_LEN), nullable=False),
    Column("extracted_data", JSON, nullable=False),
    Column("last_seen_version", Unicode(KEY_LEN), nullable=False, index=True),
    Column("modified_at", DateTime, nullable=False),
    # The reviewer who last accepted or edited this, or MODIFIED_BY_CRAWLER
    # for a revision the crawler wrote itself.
    Column("modified_by", Unicode(KEY_LEN), nullable=False),
    # Set on the superseded rows of a review, which are kept as its history.
    Column("deleted_at", DateTime, nullable=True, index=True),
)


# Each crawler version of a review keeps its own live row, so a new version
# is reviewed without discarding what was accepted for an older one.
Index(
    "ix_review_key_dataset_crawler_version_unique_not_deleted",
    review_table.c.key,
    review_table.c.dataset,
    review_table.c.crawler_version,
    unique=True,
    sqlite_where=text("deleted_at IS NULL"),
    postgresql_where=text("deleted_at IS NULL"),
)


review_entity_table = Table(
    "review_entity",
    meta,
    # If this was review.id, versioned updates of reviews would need to update these entries.
    Column("dataset", Unicode(KEY_LEN), nullable=False, index=True),
    Column("review_key", Unicode(KEY_LEN), nullable=False, index=True),
    Column("entity_id", Unicode(KEY_LEN), nullable=False),
    Column("crawler_version", Integer, nullable=False),
    Column("last_seen_version", Unicode(KEY_LEN), nullable=False, index=True),
    Index(
        "ix_review_entity_unique_key_entity_dataset_version",
        "review_key",
        "entity_id",
        "dataset",
        "crawler_version",
        unique=True,
    ),
)
