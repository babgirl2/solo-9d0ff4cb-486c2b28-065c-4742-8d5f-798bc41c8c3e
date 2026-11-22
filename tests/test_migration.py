"""Upgrading an existing (pre-rename) SQLite volume in place."""

from __future__ import annotations

import sqlite3
import sys

import pytest
from fastapi.testclient import TestClient


def _make_legacy_db(path) -> None:
    from app.db import LEGACY_SCHEMA

    conn = sqlite3.connect(path, isolation_level=None)
    try:
        conn.executescript(LEGACY_SCHEMA)
        conn.execute(
            "INSERT INTO workloads(name, ready_floor, created_at, updated_at)"
            " VALUES ('web', 1, 't0', 't0'), ('db', 0, 't0', 't0')"
        )
        conn.execute(
            "INSERT INTO nodes(name, draining, created_at, updated_at)"
            " VALUES ('n1', 1, 't0', 't0')"
        )
        for uid in ("web-0", "web-1", "web-2"):
            conn.execute(
                "INSERT INTO pods(uid, node, workload, ready, state, created_at, updated_at)"
                " VALUES (?, 'n1', 'web', 1, 'active', 't0', 't0')",
                (uid,),
            )
        conn.execute(
            "INSERT INTO pods(uid, node, workload, ready, state, created_at, updated_at)"
            " VALUES ('db-0', 'n1', 'db', 1, 'active', 't0', 't0')"
        )
        # One task dispatched before the upgrade, still open.
        conn.execute(
            "INSERT INTO eviction_tasks(id, pod_uid, node, workload, status,"
            " created_at, updated_at)"
            " VALUES ('task-old', 'web-0', 'n1', 'web', 'dispatched', 't0', 't0')"
        )
    finally:
        conn.close()


def _upgrade(tmp_path, monkeypatch):
    """Write a legacy DB, then start the app against it (runs the migration)."""
    legacy = tmp_path / "legacy.db"
    if legacy.exists():
        legacy.unlink()
    _make_legacy_db(legacy)
    for name in list(sys.modules):
        if name == "app" or name.startswith("app."):
            del sys.modules[name]
    monkeypatch.setenv("DRAIN_DB_PATH", str(legacy))
    from app.main import app

    return TestClient(app), legacy


from conftest import claim, settle  # noqa: E402


def test_legacy_volume_upgrades_and_stays_usable(tmp_path, monkeypatch):
    upgraded, _ = _upgrade(tmp_path, monkeypatch)
    with upgraded:
        wl = upgraded.get("/workloads/web").json()
        assert wl["name"] == "web"
        assert wl["previous_names"] == []
        assert wl["ready_floor"] == 1
        assert wl["effective_ready"] == 2  # one of the three is reserved
        assert wl["reserved"] == 1

        # The pre-upgrade task is intact and keeps its dispatched name.
        task = upgraded.get("/drain/tasks/task-old").json()
        assert task["workload"] == "web"
        assert task["status"] == "dispatched"

        # Rename works on the migrated workload; the old name still resolves.
        r = upgraded.post("/workloads/web/rename", json={"name": "frontend"})
        assert r.status_code == 200, r.text
        assert r.json()["name"] == "frontend"
        assert r.json()["previous_names"] == ["web"]
        assert upgraded.get("/workloads/web").json()["name"] == "frontend"

        # The pre-upgrade task settles normally after the rename.
        done = settle(upgraded, "task-old", "aborted")
        assert done["applied"] is True
        assert done["task"]["workload"] == "web"
        assert done["workloads"][0]["name"] == "frontend"
        assert upgraded.get("/workloads/frontend").json()["effective_ready"] == 3

        # New claims work on the migrated + renamed workload.
        body = claim(upgraded, "n1", limit=10)
        web_tasks = [a for a in body["approved"] if a["workload"] == "frontend"]
        assert len(web_tasks) == 2  # 3 ready, floor 1
        # The unrelated workload's pod on the same node may also be approved
        # (floor 0), but it stays on its own identity.
        assert all(
            a["workload"] == "frontend" for a in web_tasks
        )

        # The other legacy workload migrated too and is unaffected.
        assert upgraded.get("/workloads/db").json()["active_total"] == 1


def test_migration_preserves_every_row_and_is_idempotent(tmp_path, monkeypatch):
    upgraded, legacy = _upgrade(tmp_path, monkeypatch)
    with upgraded:
        pass  # startup migration ran

    client, _ = _upgrade(tmp_path, monkeypatch)  # second startup on upgraded file
    with client:
        conn = sqlite3.connect(legacy)
        try:
            assert conn.execute("SELECT COUNT(*) FROM workloads").fetchone()[0] == 2
            assert conn.execute("SELECT COUNT(*) FROM pods").fetchone()[0] == 4
            assert (
                conn.execute("SELECT COUNT(*) FROM eviction_tasks").fetchone()[0] == 1
            )
            assert (
                conn.execute("SELECT COUNT(*) FROM workload_names").fetchone()[0] == 2
            )
            assert conn.execute("PRAGMA foreign_key_check").fetchall() == []
            assert conn.execute("PRAGMA user_version").fetchone()[0] == 2
        finally:
            conn.close()


def test_migration_failure_rolls_back(tmp_path, monkeypatch):
    """A failure during the upgrade aborts it and leaves the old DB usable."""
    legacy = tmp_path / "broken.db"
    _make_legacy_db(legacy)
    conn = sqlite3.connect(legacy, isolation_level=None)
    try:
        # Occupy the migration's temporary table name, so the upgrade fails
        # after it has started.
        conn.execute("CREATE TABLE workloads_v2 (x TEXT)")
    finally:
        conn.close()

    from app import db

    with pytest.raises(RuntimeError, match="migration failed"):
        db.init_db(legacy)

    # The original schema and rows are untouched.
    conn = sqlite3.connect(legacy)
    try:
        assert conn.execute("SELECT COUNT(*) FROM workloads").fetchone()[0] == 2
        assert conn.execute("SELECT COUNT(*) FROM pods").fetchone()[0] == 4
        cols = {r[1] for r in conn.execute("PRAGMA table_info(workloads)")}
        assert "id" not in cols  # still the legacy shape
    finally:
        conn.close()


def test_migration_refuses_to_drop_orphan_rows(tmp_path):
    """A pod referencing an unknown workload aborts the upgrade, losing nothing."""
    legacy = tmp_path / "orphan.db"
    _make_legacy_db(legacy)
    conn = sqlite3.connect(legacy, isolation_level=None)
    try:
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.execute(
            "INSERT INTO pods(uid, node, workload, ready, state, created_at, updated_at)"
            " VALUES ('ghost', 'n1', 'does-not-exist', 1, 'active', 't0', 't0')"
        )
    finally:
        conn.close()

    from app import db

    with pytest.raises(RuntimeError, match="cannot migrate pods"):
        db.init_db(legacy)

    conn = sqlite3.connect(legacy)
    try:
        assert conn.execute("SELECT COUNT(*) FROM pods").fetchone()[0] == 5
        assert conn.execute("SELECT COUNT(*) FROM workloads").fetchone()[0] == 2
    finally:
        conn.close()
