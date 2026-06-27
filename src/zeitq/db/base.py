"""Declarative base and schema name for zeitq's tables.

zeitq owns its own SQLAlchemy ``Base`` so its models can be created/migrated
independently of any host application's metadata. All tables live in the
``scheduler`` Postgres schema.
"""

from sqlalchemy.orm import declarative_base

# Postgres schema that owns the scheduler tables.
SCHEMA = "scheduler"

Base = declarative_base()

__all__ = ["Base", "SCHEMA"]
