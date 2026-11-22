"""SQLite storage for the drain coordinator.

The database is the single source of truth.  In particular, an eviction
reservation is *derived* from ``eviction_tasks`` rows that are still in the
``dispatched`` state, so a process restart cannot lose the fact that a pod has
already been handed to a node agent.

Workloads have a stable internal ``id`` and a registry of names
(``workload_names``).  A rename changes the workload's current name and keeps
the old name in the registry as a historical alias.  Pods and tasks reference
the stable id, so a rename never moves counts or splits the eviction budget;
tasks additionally keep the workload name they were dispatched under.
"""

from __future__ import annotations

import os
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

DEFAULT_DB_PATH = Path(__file__).resolve().parent.parent / "data" / "drain.db"

SCHEMA = (
    """
CREATE TABLE IF NOT EXISTS workloads (
    id           TEXT PRIMARY KEY,
    name         TEXT NOT NULL UNIQUE,
    ready_floor  INTEGER NOT NULL CHECK (ready_floor >= 0),
    created_at   TEXT NOT NULL,
    updated_at   TEXT NOT NULL
)
""",
    """
-- Every name a workload has ever had.  Exactly one row per workload is
-- current; old names stay resolvable as aliases and can never be reused.
CREATE TABLE IF NOT EXISTS workload_names (
    name         TEXT PRIMARY KEY,
    workload_id  TEXT NOT NULL REFERENCES workloads(id),
    is_current   INTEGER NOT NULL DEFAULT 0 CHECK (is_current IN (0, 1)),
    created_at   TEXT NOT NULL
)
""",
    """
CREATE UNIQUE INDEX IF NOT EXISTS uq_workload_names_one_current
    ON workload_names(workload_id) WHERE is_current = 1
""",
    """
CREATE TABLE IF NOT EXISTS nodes (
    name        TEXT PRIMARY KEY,
    draining    INTEGER NOT NULL DEFAULT 0 CHECK (draining IN (0, 1)),
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
)
""",
    """
CREATE TABLE IF NOT EXISTS pods (
    uid          TEXT PRIMARY KEY,
    node         TEXT NOT NULL REFERENCES nodes(name),
    workload_id  TEXT NOT NULL REFERENCES workloads(id),
    ready        INTEGER NOT NULL CHECK (ready IN (0, 1)),
    state        TEXT NOT NULL CHECK (state IN ('active', 'evicted', 'removed')),
    created_at   TEXT NOT NULL,
    updated_at   TEXT NOT NULL,
    retired_at   TEXT
)
""",
    """
CREATE INDEX IF NOT EXISTS idx_pods_workload_state_ready
    ON pods(workload_id, state, ready)
""",
    """
CREATE INDEX IF NOT EXISTS idx_pods_node_state
    ON pods(node, state)
""",
    """
CREATE TABLE IF NOT EXISTS eviction_tasks (
    id              TEXT PRIMARY KEY,
    pod_uid         TEXT NOT NULL REFERENCES pods(uid),
    node            TEXT NOT NULL,
    workload_id     TEXT NOT NULL REFERENCES workloads(id),
    -- Snapshot of the workload name at dispatch time.  A later rename must
    -- not rewrite history for an already-issued task.
    workload        TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('dispatched', 'succeeded', 'aborted')),
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    resolved_at     TEXT,
    result_note     TEXT
)
""",
    """
-- One pod can be handed to at most one unresolved eviction at a time.
CREATE UNIQUE INDEX IF NOT EXISTS uq_open_task_per_pod
    ON eviction_tasks(pod_uid) WHERE status = 'dispatched'
""",
    """
CREATE INDEX IF NOT EXISTS idx_tasks_status_workload
    ON eviction_tasks(status, workload_id)
""",
    """
CREATE INDEX IF NOT EXISTS idx_tasks_pod_created
    ON eviction_tasks(pod_uid, created_at)
""",
    """
CREATE TABLE IF NOT EXISTS report_events (
    report_id     TEXT PRIMARY KEY,
    kind          TEXT NOT NULL,
    target        TEXT NOT NULL,
    response_json TEXT NOT NULL,
    received_at   TEXT NOT NULL
)
""",
)

SCHEMA_VERSION = 2

# Schema as shipped before workload identity existed.  Used only by the
# migration test and by ``_migrate_legacy_schema``.
LEGACY_SCHEMA = """
CREATE TABLE IF NOT EXISTS workloads (
    name         TEXT PRIMARY KEY,
    ready_floor  INTEGER NOT NULL CHECK (ready_floor >= 0),
    created_at   TEXT NOT NULL,
    updated_at   TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS nodes (
    name        TEXT PRIMARY KEY,
    draining    INTEGER NOT NULL DEFAULT 0 CHECK (draining IN (0, 1)),
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS pods (
    uid         TEXT PRIMARY KEY,
    node        TEXT NOT NULL REFERENCES nodes(name),
    workload    TEXT NOT NULL REFERENCES workloads(name),
    ready       INTEGER NOT NULL CHECK (ready IN (0, 1)),
    state       TEXT NOT NULL CHECK (state IN ('active', 'evicted', 'removed')),
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    retired_at  TEXT
);
CREATE TABLE IF NOT EXISTS eviction_tasks (
    id              TEXT PRIMARY KEY,
    pod_uid         TEXT NOT NULL REFERENCES pods(uid),
    node            TEXT NOT NULL,
    workload        TEXT NOT NULL REFERENCES workloads(name),
    status          TEXT NOT NULL CHECK (status IN ('dispatched', 'succeeded', 'aborted')),
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    resolved_at     TEXT,
    result_note     TEXT
);
CREATE TABLE IF NOT EXISTS report_events (
    report_id     TEXT PRIMARY KEY,
    kind          TEXT NOT NULL,
    target        TEXT NOT NULL,
    response_json TEXT NOT NULL,
    received_at   TEXT NOT NULL
);
"""


def db_path_from_env() -> Path:
    return Path(os.environ.get("DRAIN_DB_PATH", str(DEFAULT_DB_PATH)))


def busy_timeout_ms() -> int:
    return int(os.environ.get("DRAIN_BUSY_TIMEOUT_MS", "15000"))


def connect(path: str | Path) -> sqlite3.Connection:
    """Open a connection suitable for explicit BEGIN IMMEDIATE transactions."""
    conn = sqlite3.connect(
        str(path),
        timeout=busy_timeout_ms() / 1000.0,
        isolation_level=None,  # autocommit; transactions are explicit
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout = {busy_timeout_ms()}")
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA synchronous = FULL")
    return conn


def _table_info(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row["name"] for row in conn.execute(f"PRAGMA table_info({table})")}


def _migrate_legacy_schema(conn: sqlite3.Connection) -> None:
    """Upgrade an existing pre-rename database in place.

    The caller must hold ``BEGIN IMMEDIATE`` and must have switched foreign
    keys off (SQLite only honours that pragma outside a transaction).  The
    migration is all-or-nothing: on any error the caller rolls back, leaving
    the legacy database fully usable.
    """
    conn.execute(
        """
        CREATE TABLE workloads_v2 (
            id           TEXT PRIMARY KEY,
            name         TEXT NOT NULL UNIQUE,
            ready_floor  INTEGER NOT NULL CHECK (ready_floor >= 0),
            created_at   TEXT NOT NULL,
            updated_at   TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE workload_names_v2 (
            name         TEXT PRIMARY KEY,
            workload_id  TEXT NOT NULL REFERENCES workloads_v2(id),
            is_current   INTEGER NOT NULL DEFAULT 0 CHECK (is_current IN (0, 1)),
            created_at   TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE pods_v2 (
            uid          TEXT PRIMARY KEY,
            node         TEXT NOT NULL REFERENCES nodes(name),
            workload_id  TEXT NOT NULL REFERENCES workloads_v2(id),
            ready        INTEGER NOT NULL CHECK (ready IN (0, 1)),
            state        TEXT NOT NULL CHECK (state IN ('active', 'evicted', 'removed')),
            created_at   TEXT NOT NULL,
            updated_at   TEXT NOT NULL,
            retired_at   TEXT
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE eviction_tasks_v2 (
            id              TEXT PRIMARY KEY,
            pod_uid         TEXT NOT NULL REFERENCES pods_v2(uid),
            node            TEXT NOT NULL,
            workload_id     TEXT NOT NULL REFERENCES workloads_v2(id),
            workload        TEXT NOT NULL,
            status          TEXT NOT NULL CHECK (status IN ('dispatched', 'succeeded', 'aborted')),
            created_at      TEXT NOT NULL,
            updated_at      TEXT NOT NULL,
            resolved_at     TEXT,
            result_note     TEXT
        )
        """
    )

    conn.execute(
        "INSERT INTO workloads_v2(id, name, ready_floor, created_at, updated_at)"
        " SELECT lower(hex(randomblob(16))), name, ready_floor, created_at, updated_at"
        " FROM workloads"
    )
    conn.execute(
        "INSERT INTO workload_names_v2(name, workload_id, is_current, created_at)"
        " SELECT w.name, v.id, 1, w.created_at"
        " FROM workloads w JOIN workloads_v2 v ON v.name = w.name"
    )
    conn.execute(
        "INSERT INTO pods_v2(uid, node, workload_id, ready, state,"
        " created_at, updated_at, retired_at)"
        " SELECT p.uid, p.node, v.id, p.ready, p.state,"
        "        p.created_at, p.updated_at, p.retired_at"
        " FROM pods p JOIN workloads_v2 v ON v.name = p.workload"
    )
    conn.execute(
        "INSERT INTO eviction_tasks_v2(id, pod_uid, node, workload_id, workload,"
        " status, created_at, updated_at, resolved_at, result_note)"
        " SELECT t.id, t.pod_uid, t.node, v.id, t.workload,"
        "        t.status, t.created_at, t.updated_at, t.resolved_at, t.result_note"
        " FROM eviction_tasks t JOIN workloads_v2 v ON v.name = t.workload"
    )

    # The joins above silently drop rows whose workload name does not resolve.
    # That could only happen in a database written with foreign keys disabled;
    # refuse the upgrade rather than lose registrations or tasks.
    for legacy, new in (
        ("workloads", "workloads_v2"),
        ("pods", "pods_v2"),
        ("eviction_tasks", "eviction_tasks_v2"),
    ):
        before = conn.execute(f"SELECT COUNT(*) AS n FROM {legacy}").fetchone()["n"]
        after = conn.execute(f"SELECT COUNT(*) AS n FROM {new}").fetchone()["n"]
        if before != after:
            raise sqlite3.IntegrityError(
                f"cannot migrate {legacy}: {before - after} row(s) reference an"
                " unknown workload"
            )

    conn.execute("DROP TABLE eviction_tasks")
    conn.execute("DROP TABLE pods")
    conn.execute("DROP TABLE workloads")
    conn.execute("ALTER TABLE workloads_v2 RENAME TO workloads")
    conn.execute("ALTER TABLE workload_names_v2 RENAME TO workload_names")
    conn.execute("ALTER TABLE pods_v2 RENAME TO pods")
    conn.execute("ALTER TABLE eviction_tasks_v2 RENAME TO eviction_tasks")

    for statement in SCHEMA:
        conn.execute(statement)
    conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")


def _migrate_if_needed(conn: sqlite3.Connection) -> None:
    tables = {
        row["name"]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    if "workloads" not in tables:
        return
    if "id" in _table_info(conn, "workloads"):
        return
    _migrate_legacy_schema(conn)


def init_db(path: str | Path) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Several uvicorn workers may run this at once on a fresh volume.  Setting
    # WAL mode can return SQLITE_BUSY even with a busy handler, so retry.
    last: sqlite3.OperationalError | None = None
    for _ in range(50):
        conn = connect(path)
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            # The schema check and the migration run under one write lock so
            # two workers starting against a legacy volume cannot both migrate
            # (or observe a half-migrated schema).
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("BEGIN IMMEDIATE")
            try:
                _migrate_if_needed(conn)
            except (sqlite3.Error, ValueError) as exc:
                conn.execute("ROLLBACK")
                # A half-usable upgrade is worse than refusing to start: the
                # legacy volume stays intact for an operator to inspect.
                raise RuntimeError(
                    f"database migration failed; the existing data was left"
                    f" unchanged: {exc}"
                ) from exc
            else:
                conn.execute("COMMIT")
            conn.execute("PRAGMA foreign_keys = ON")
            # The schema is idempotent and safe to run on every start.  It is
            # executed as individual statements so it stays inside the
            # autocommit connection rather than executescript's own COMMIT.
            for statement in SCHEMA:
                conn.execute(statement)
            conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            return
        except sqlite3.OperationalError as exc:  # pragma: no cover - timing
            last = exc
            time.sleep(0.05)
        finally:
            conn.close()
    if last is not None:  # pragma: no cover - timing
        raise last


@contextmanager
def transaction(conn: sqlite3.Connection, *, immediate: bool = False) -> Iterator[sqlite3.Connection]:
    """Run a block in a SQLite transaction, rolling back on any exception.

    ``BEGIN IMMEDIATE`` takes the write lock up front, which is what makes
    concurrent claims serialize: a second claim cannot read the ready counts
    until the first claim has committed its reservations.
    """
    conn.execute("BEGIN IMMEDIATE" if immediate else "BEGIN")
    try:
        yield conn
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        raise
    else:
        conn.execute("COMMIT")
