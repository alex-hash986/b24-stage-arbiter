"""SQLite schema and atomic write transactions."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS audit_log (
    event_id TEXT PRIMARY KEY NOT NULL,
    deal_id INTEGER NOT NULL,
    category_id INTEGER NOT NULL,
    stage_id TEXT NOT NULL,
    event_json TEXT NOT NULL,
    context_sha256 TEXT,
    verdict_json TEXT NOT NULL,
    processed_at TEXT NOT NULL,
    effect_errors TEXT
);
CREATE TABLE IF NOT EXISTS suppressed_transitions (
    deal_id INTEGER NOT NULL,
    category_id INTEGER NOT NULL,
    stage_id TEXT NOT NULL,
    expires_at REAL NOT NULL,
    PRIMARY KEY (deal_id, category_id, stage_id)
);
CREATE TABLE IF NOT EXISTS bounce_tracker (
    deal_id INTEGER NOT NULL,
    category_id INTEGER NOT NULL,
    stage_id TEXT NOT NULL,
    context_sha256 TEXT NOT NULL,
    retries INTEGER NOT NULL CHECK (retries BETWEEN 0 AND 3),
    verdict_json TEXT NOT NULL,
    PRIMARY KEY (deal_id, category_id, stage_id)
);
"""


class Storage:
    """File-backed arbitration state."""

    def __init__(self, path: Path) -> None:
        self.path = path

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Serialize event decisions and commit their state and audit together."""
        with closing(sqlite3.connect(self.path, isolation_level=None)) as connection:
            connection.execute("PRAGMA busy_timeout=5000")
            connection.execute("PRAGMA foreign_keys=ON")
            mode = connection.execute("PRAGMA journal_mode=WAL").fetchone()
            if mode is None or mode[0] != "wal":
                raise RuntimeError("SQLite WAL mode unavailable")
            connection.execute("BEGIN IMMEDIATE")
            with connection:
                yield connection

    def initialize(self) -> None:
        """Create the schema idempotently."""
        with self.transaction() as connection:
            for statement in SCHEMA.strip().rstrip(";").split(";"):
                connection.execute(statement)

            columns = connection.execute("PRAGMA table_info(audit_log)")
            if "effect_errors" not in {row[1] for row in columns}:
                connection.execute(
                    "ALTER TABLE audit_log ADD COLUMN effect_errors TEXT"
                )

    @contextmanager
    def reader(self) -> Iterator[sqlite3.Connection]:
        """Read a consistent snapshot without creating or updating the database."""
        uri = f"{self.path.resolve().as_uri()}?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=5)) as connection:
            connection.row_factory = sqlite3.Row
            connection.execute("BEGIN")
            yield connection

    def healthy(self) -> bool:
        """Check the active database without changing its journal mode."""
        with closing(sqlite3.connect(self.path, timeout=5)) as connection:
            mode = connection.execute("PRAGMA journal_mode").fetchone()
            connection.execute("SELECT event_id FROM audit_log LIMIT 1")
            return mode is not None and mode[0] == "wal"
