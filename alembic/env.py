from __future__ import annotations

import os
from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool, text

from meow_toilet.config import get_settings
from meow_toilet.services.sql_task_store import Base


config = context.config

# Stable arbitrary key for the PostgreSQL advisory lock that serializes migrations.
_MIGRATION_ADVISORY_LOCK_KEY = 0x6D656F77  # "meow"

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def _resolve_database_url() -> str:
    return os.getenv("DATABASE_URL", get_settings().database_url)


def run_migrations_offline() -> None:
    url = _resolve_database_url()
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )

    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    configuration = config.get_section(config.config_ini_section, {})
    configuration["sqlalchemy.url"] = _resolve_database_url()
    connectable = engine_from_config(
        configuration,
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)

        with context.begin_transaction():
            # Multiple services (web, scheduler, worker) run `alembic upgrade head`
            # at once against a shared database. On a fresh database they race on
            # catalog DDL (e.g. creating alembic_version) and one fails with a
            # UniqueViolation. A transaction-scoped advisory lock serializes them:
            # the first migrates while the others wait, then find nothing pending.
            # Released automatically when this migration transaction ends.
            if connection.dialect.name == "postgresql":
                connection.execute(
                    text("SELECT pg_advisory_xact_lock(:key)"),
                    {"key": _MIGRATION_ADVISORY_LOCK_KEY},
                )

            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
