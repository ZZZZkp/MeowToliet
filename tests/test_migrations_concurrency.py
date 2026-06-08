from __future__ import annotations

import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _postgres_url() -> str | None:
    url = os.getenv("DATABASE_URL", "")
    return url if url.startswith("postgresql") else None


@pytest.mark.skipif(
    _postgres_url() is None, reason="requires a postgresql DATABASE_URL"
)
def test_concurrent_alembic_upgrade_on_fresh_database_does_not_collide() -> None:
    """Several services run `alembic upgrade head` at once against a fresh database.

    Without serialization they race on catalog DDL and one fails with
    UniqueViolation on pg_type_typname_nsp_index (then crash-restarts). All
    concurrent upgrades must succeed.
    """
    base_url = _postgres_url()
    assert base_url is not None

    temp_db = f"meow_migrate_test_{uuid.uuid4().hex[:12]}"
    admin_engine = create_engine(base_url, isolation_level="AUTOCOMMIT")
    try:
        with admin_engine.connect() as connection:
            connection.execute(text(f'CREATE DATABASE "{temp_db}"'))

        temp_url = base_url.rsplit("/", 1)[0] + "/" + temp_db
        env = {**os.environ, "DATABASE_URL": temp_url, "PYTHONPATH": "src"}

        worker_count = 6
        processes = [
            subprocess.Popen(
                [sys.executable, "-m", "alembic", "upgrade", "head"],
                cwd=str(PROJECT_ROOT),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
            )
            for _ in range(worker_count)
        ]

        failures: list[str] = []
        for process in processes:
            output, _ = process.communicate(timeout=180)
            if process.returncode != 0:
                failures.append(output.decode(errors="replace"))

        assert not failures, (
            f"{len(failures)}/{worker_count} concurrent alembic upgrades failed:\n"
            + "\n---\n".join(failures)
        )
    finally:
        with admin_engine.connect() as connection:
            connection.execute(
                text(f'DROP DATABASE IF EXISTS "{temp_db}" WITH (FORCE)')
            )
        admin_engine.dispose()
