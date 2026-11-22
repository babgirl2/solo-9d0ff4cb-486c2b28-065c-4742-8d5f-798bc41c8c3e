"""Domain logic for the drain coordinator.

Design notes
------------

* **Reservations are derived, never stored as a subtractive counter.**  A pod
  that has been handed to a node agent is still ``state='active'`` but has an
  open (``dispatched``) eviction task.  The effective ready count for a
  workload is therefore::

      active pods with ready=1 and NO open eviction task

  Dispatched pods consequently count as unavailable even if they keep
  reporting ready, and the fact is recomputed from SQLite after a restart
  instead of living in process memory.

* **Claims serialize through ``BEGIN IMMEDIATE``.**  A claim reads the
  effective counts and inserts its reservations inside one write transaction,
  so two concurrent claims cannot both spend the same ready replica.

* **A task is bound to a specific pod uid.**  Pod uids are immutable, and a
  retired uid can never be re-registered, so a late report for an old task can
  never affect a replacement pod or a newer task.  Reporting on an
  already-settled task is a no-op acknowledged as such.

* **Workload identity is an id, not a name.**  Pods, tasks and readiness
  accounting reference ``workloads.id``; names live in a registry
  (``workload_names``) where every historical name remains a resolvable alias.
  Renaming updates the current name in one transaction.  Because all writes
  take ``BEGIN IMMEDIATE``, a rename interleaved with a registration, claim or
  report is seen by each operation either wholly before or wholly after.
  Tasks additionally keep the name they were dispatched under, so settling an
  old task never rewrites its history.

* **Reports are idempotent by optional ``report_id``** and stale reports are
  acknowledged without mutating state.
"""

from __future__ import annotations

import json
import sqlite3
import uuid
from datetime import datetime, timezone
from typing import Any, Iterable

from . import db
from .models import (
    ApprovedEviction,
    ClaimResponse,
    EvictionResultIn,
    EvictionTaskOut,
    NodeOut,
    PodOut,
    PodUpsert,
    StatusOut,
    WaitingPod,
    WorkloadOut,
)

OPEN_TASK_REASON = "eviction_in_progress"
FLOOR_REASON = "ready_floor_limit"
LIMIT_REASON = "limit_reached"

ACTIVE = "active"
EVICTED = "evicted"
REMOVED = "removed"
DISPATCHED = "dispatched"

# Pods are joined with their workload's *current* name so every read shows the
# post-rename name without having to rewrite pod rows on rename.
_POD_SELECT = (
    "SELECT p.*, wn.name AS workload_name"
    " FROM pods p"
    " JOIN workload_names wn"
    "   ON wn.workload_id = p.workload_id AND wn.is_current = 1"
)


class Conflict(Exception):
    """Request conflicts with current state (HTTP 409)."""


class NotFound(Exception):
    """Referenced entity does not exist (HTTP 404)."""


def now_iso() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def _connect() -> sqlite3.Connection:
    return db.connect(db.db_path_from_env())


# ---------------------------------------------------------------------------
# Workload identity helpers


def _workload_by_name(conn: sqlite3.Connection, name: str) -> sqlite3.Row | None:
    """Resolve a current name *or* a historical alias to its workload."""
    return conn.execute(
        "SELECT w.* FROM workload_names wn"
        " JOIN workloads w ON w.id = wn.workload_id"
        " WHERE wn.name = ?",
        (name,),
    ).fetchone()


def _current_name(conn: sqlite3.Connection, workload_id: str) -> str | None:
    row = conn.execute(
        "SELECT name FROM workload_names"
        " WHERE workload_id = ? AND is_current = 1",
        (workload_id,),
    ).fetchone()
    return row["name"] if row else None


def _name_rows(conn: sqlite3.Connection, workload_id: str) -> list[sqlite3.Row]:
    # Current name first, then the most recent alias.  rowid breaks ties when
    # several renames happen within the same millisecond.
    return conn.execute(
        "SELECT name, is_current, created_at FROM workload_names"
        " WHERE workload_id = ?"
        " ORDER BY is_current DESC, created_at DESC, rowid DESC",
        (workload_id,),
    ).fetchall()


# ---------------------------------------------------------------------------
# Row helpers


def _open_task_id(conn: sqlite3.Connection, pod_uid: str) -> str | None:
    row = conn.execute(
        "SELECT id FROM eviction_tasks WHERE pod_uid = ? AND status = 'dispatched'",
        (pod_uid,),
    ).fetchone()
    return row["id"] if row else None


def _pod_out(conn: sqlite3.Connection, row: sqlite3.Row) -> PodOut:
    open_id = _open_task_id(conn, row["uid"])
    effective = (
        row["state"] == ACTIVE and bool(row["ready"]) and open_id is None
    )
    return PodOut(
        uid=row["uid"],
        node=row["node"],
        workload=row["workload_name"],
        ready=bool(row["ready"]),
        state=row["state"],
        effective_ready=effective,
        open_task_id=open_id,
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        retired_at=row["retired_at"],
    )


def _task_out(row: sqlite3.Row) -> EvictionTaskOut:
    # ``workload`` is the snapshot taken at dispatch time; a rename does not
    # rewrite tasks that were already handed out.
    return EvictionTaskOut(
        task_id=row["id"],
        pod_uid=row["pod_uid"],
        node=row["node"],
        workload=row["workload"],
        status=row["status"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        resolved_at=row["resolved_at"],
        result_note=row["result_note"],
    )


def _workload_out(conn: sqlite3.Connection, wl: sqlite3.Row) -> WorkloadOut:
    """Build stats for one workload row, counted by stable id."""
    wid = wl["id"]
    name = _current_name(conn, wid)
    active_total = conn.execute(
        "SELECT COUNT(*) AS n FROM pods WHERE workload_id = ? AND state = 'active'",
        (wid,),
    ).fetchone()["n"]
    active_ready = conn.execute(
        "SELECT COUNT(*) AS n FROM pods"
        " WHERE workload_id = ? AND state = 'active' AND ready = 1",
        (wid,),
    ).fetchone()["n"]
    effective_ready = conn.execute(
        "SELECT COUNT(*) AS n FROM pods p"
        " WHERE p.workload_id = ? AND p.state = 'active' AND p.ready = 1"
        "   AND NOT EXISTS ("
        "     SELECT 1 FROM eviction_tasks t"
        "     WHERE t.pod_uid = p.uid AND t.status = 'dispatched'"
        "   )",
        (wid,),
    ).fetchone()["n"]
    reserved = conn.execute(
        "SELECT COUNT(*) AS n FROM eviction_tasks"
        " WHERE workload_id = ? AND status = 'dispatched'",
        (wid,),
    ).fetchone()["n"]
    evicted = conn.execute(
        "SELECT COUNT(*) AS n FROM pods WHERE workload_id = ? AND state = 'evicted'",
        (wid,),
    ).fetchone()["n"]
    removed = conn.execute(
        "SELECT COUNT(*) AS n FROM pods WHERE workload_id = ? AND state = 'removed'",
        (wid,),
    ).fetchone()["n"]
    return WorkloadOut(
        name=name,
        ready_floor=wl["ready_floor"],
        active_total=active_total,
        active_ready=active_ready,
        reserved=reserved,
        effective_ready=effective_ready,
        evicted=evicted,
        removed=removed,
        previous_names=[
            r["name"] for r in _name_rows(conn, wid) if not r["is_current"]
        ],
        created_at=wl["created_at"],
        updated_at=wl["updated_at"],
    )


def _workload_stats(
    conn: sqlite3.Connection, workload_ids: Iterable[str]
) -> list[WorkloadOut]:
    rows = []
    for wid in dict.fromkeys(workload_ids):
        wl = conn.execute("SELECT * FROM workloads WHERE id = ?", (wid,)).fetchone()
        if wl is not None:
            rows.append(wl)
    # ``workloads.name`` always holds the current name, so output order is
    # stable and human-friendly after a rename.
    rows.sort(key=lambda r: r["name"])
    return [_workload_out(conn, wl) for wl in rows]


def _ensure_node(conn: sqlite3.Connection, name: str, *, draining: bool = False) -> sqlite3.Row:
    ts = now_iso()
    row = conn.execute("SELECT * FROM nodes WHERE name = ?", (name,)).fetchone()
    if row is None:
        conn.execute(
            "INSERT INTO nodes(name, draining, created_at, updated_at)"
            " VALUES (?, ?, ?, ?)",
            (name, 1 if draining else 0, ts, ts),
        )
    elif draining and not row["draining"]:
        conn.execute(
            "UPDATE nodes SET draining = 1, updated_at = ? WHERE name = ?",
            (ts, name),
        )
    return conn.execute("SELECT * FROM nodes WHERE name = ?", (name,)).fetchone()


# ---------------------------------------------------------------------------
# Idempotency


def _replay_report(
    conn: sqlite3.Connection, report_id: str, kind: str, target: str
) -> dict[str, Any] | None:
    """Return the stored *decision* for a replayed report.

    Only the decision fields (``applied`` / ``note`` / ``ignored_reason``) are
    reused.  Entity state is deliberately left out: the caller refreshes it
    from the database so a replay never reports stale counters.
    """
    row = conn.execute(
        "SELECT * FROM report_events WHERE report_id = ?", (report_id,)
    ).fetchone()
    if row is None:
        return None
    if row["kind"] != kind or row["target"] != target:
        raise Conflict(
            f"report_id {report_id!r} was already used for {row['kind']}:{row['target']}"
        )
    stored = json.loads(row["response_json"])
    return {
        "applied": stored["applied"],
        "duplicate": True,
        "note": stored.get("note"),
        "ignored_reason": stored.get("ignored_reason"),
    }


def _store_report(
    conn: sqlite3.Connection,
    report_id: str | None,
    kind: str,
    target: str,
    payload: dict[str, Any],
) -> None:
    if report_id is None:
        return
    conn.execute(
        "INSERT INTO report_events(report_id, kind, target, response_json, received_at)"
        " VALUES (?, ?, ?, ?, ?)",
        (report_id, kind, target, json.dumps(payload), now_iso()),
    )


# ---------------------------------------------------------------------------
# Workloads / nodes


def upsert_workload(name: str, ready_floor: int) -> WorkloadOut:
    """Register a workload, or update the floor via its current or old name."""
    ts = now_iso()
    conn = _connect()
    try:
        with db.transaction(conn, immediate=True):
            existing = _workload_by_name(conn, name)
            if existing is not None:
                conn.execute(
                    "UPDATE workloads SET ready_floor = ?, updated_at = ? WHERE id = ?",
                    (ready_floor, ts, existing["id"]),
                )
                wid = existing["id"]
            else:
                wid = uuid.uuid4().hex
                conn.execute(
                    "INSERT INTO workloads(id, name, ready_floor, created_at, updated_at)"
                    " VALUES (?, ?, ?, ?, ?)",
                    (wid, name, ready_floor, ts, ts),
                )
                conn.execute(
                    "INSERT INTO workload_names(name, workload_id, is_current, created_at)"
                    " VALUES (?, ?, 1, ?)",
                    (name, wid, ts),
                )
            wl = conn.execute("SELECT * FROM workloads WHERE id = ?", (wid,)).fetchone()
            return _workload_out(conn, wl)
    finally:
        conn.close()


def rename_workload(current_name: str, new_name: str) -> WorkloadOut:
    """Give a workload a new current name; keep the old one as an alias.

    A rename is initiated from the workload's *current* name; the previous
    name is only an alias and cannot start another rename.  The target is
    rejected if it has ever been used as a name (current or historical) by any
    workload.  The whole switch happens in one write transaction, so
    concurrent registration / claims / reports observe either the complete
    pre-rename or the complete post-rename state.
    """
    conn = _connect()
    try:
        with db.transaction(conn, immediate=True):
            wl = conn.execute(
                "SELECT * FROM workloads WHERE name = ?", (current_name,)
            ).fetchone()
            if wl is None:
                alias = _workload_by_name(conn, current_name)
                if alias is not None:
                    raise Conflict(
                        f"{current_name!r} is a previous name; rename from the"
                        f" current name {_current_name(conn, alias['id'])!r}"
                    )
                raise NotFound(f"workload {current_name!r} not found")
            if conn.execute(
                "SELECT 1 FROM workload_names WHERE name = ?", (new_name,)
            ).fetchone():
                raise Conflict(
                    f"name {new_name!r} is already in use as a current or previous"
                    " workload name"
                )
            ts = now_iso()
            conn.execute(
                "UPDATE workload_names SET is_current = 0 WHERE workload_id = ?",
                (wl["id"],),
            )
            conn.execute(
                "INSERT INTO workload_names(name, workload_id, is_current, created_at)"
                " VALUES (?, ?, 1, ?)",
                (new_name, wl["id"], ts),
            )
            conn.execute(
                "UPDATE workloads SET name = ?, updated_at = ? WHERE id = ?",
                (new_name, ts, wl["id"]),
            )
            wl = conn.execute(
                "SELECT * FROM workloads WHERE id = ?", (wl["id"],)
            ).fetchone()
            return _workload_out(conn, wl)
    finally:
        conn.close()


def get_workload(name: str) -> WorkloadOut:
    conn = _connect()
    try:
        # Deferred read transaction: the name lookup and the counters it
        # describes come from one snapshot, so a concurrent rename is seen
        # either wholly before or wholly after.
        with db.transaction(conn):
            wl = _workload_by_name(conn, name)
            if wl is None:
                raise NotFound(f"workload {name!r} not found")
            return _workload_out(conn, wl)
    finally:
        conn.close()


def list_workloads() -> list[WorkloadOut]:
    conn = _connect()
    try:
        with db.transaction(conn):
            rows = conn.execute("SELECT * FROM workloads ORDER BY name").fetchall()
            return [_workload_out(conn, wl) for wl in rows]
    finally:
        conn.close()


def upsert_node(name: str, draining: bool | None = None) -> NodeOut:
    conn = _connect()
    try:
        with db.transaction(conn, immediate=True):
            row = _ensure_node(conn, name, draining=bool(draining))
            if draining is not None and bool(row["draining"]) != draining:
                ts = now_iso()
                conn.execute(
                    "UPDATE nodes SET draining = ?, updated_at = ? WHERE name = ?",
                    (1 if draining else 0, ts, name),
                )
            row = conn.execute("SELECT * FROM nodes WHERE name = ?", (name,)).fetchone()
            count = conn.execute(
                "SELECT COUNT(*) AS n FROM pods WHERE node = ? AND state = 'active'",
                (name,),
            ).fetchone()["n"]
            return NodeOut(
                name=row["name"],
                draining=bool(row["draining"]),
                pod_count=count,
                created_at=row["created_at"],
                updated_at=row["updated_at"],
            )
    finally:
        conn.close()


def list_nodes() -> list[NodeOut]:
    conn = _connect()
    try:
        out = []
        for row in conn.execute("SELECT * FROM nodes ORDER BY name"):
            count = conn.execute(
                "SELECT COUNT(*) AS n FROM pods WHERE node = ? AND state = 'active'",
                (row["name"],),
            ).fetchone()["n"]
            out.append(
                NodeOut(
                    name=row["name"],
                    draining=bool(row["draining"]),
                    pod_count=count,
                    created_at=row["created_at"],
                    updated_at=row["updated_at"],
                )
            )
        return out
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Pods


def upsert_pod(body: PodUpsert) -> PodOut:
    conn = _connect()
    try:
        with db.transaction(conn, immediate=True):
            # Resolve through the name registry: the old name keeps working
            # after a rename and identifies the same workload.
            workload = _workload_by_name(conn, body.workload)
            if workload is None:
                raise NotFound(
                    f"workload {body.workload!r} is not registered; register its ready_floor first"
                )
            _ensure_node(conn, body.node)
            ts = now_iso()
            existing = conn.execute(
                "SELECT * FROM pods WHERE uid = ?", (body.uid,)
            ).fetchone()
            if existing is None:
                conn.execute(
                    "INSERT INTO pods(uid, node, workload_id, ready, state,"
                    " created_at, updated_at)"
                    " VALUES (?, ?, ?, ?, 'active', ?, ?)",
                    (body.uid, body.node, workload["id"], int(body.ready), ts, ts),
                )
            elif existing["state"] == ACTIVE:
                if existing["workload_id"] != workload["id"]:
                    raise Conflict(
                        f"pod {body.uid!r} already belongs to workload"
                        f" {_current_name(conn, existing['workload_id'])!r}"
                    )
                if existing["node"] != body.node:
                    # Uids are immutable and a pod cannot change node without
                    # being recreated; a "move" is a new pod with a new uid.
                    raise Conflict(
                        f"pod {body.uid!r} is registered on node"
                        f" {existing['node']!r}, not {body.node!r}"
                    )
                # Same uid means the same pod incarnation.  If an eviction is
                # outstanding it stays outstanding and the pod stays counted
                # as unavailable until it is settled.
                conn.execute(
                    "UPDATE pods SET ready = ?, updated_at = ? WHERE uid = ?",
                    (int(body.ready), ts, body.uid),
                )
            else:
                # A pod uid is immutable in Kubernetes.  A uid that this
                # coordinator has already retired is terminal; resurrecting it
                # via a routine inventory re-registration would make a removed
                # pod count again.  Replacements must use a new uid.
                raise Conflict(
                    f"pod {body.uid!r} is {existing['state']};"
                    " register the replacement with a new uid"
                )
            row = conn.execute(
                _POD_SELECT + " WHERE p.uid = ?", (body.uid,)
            ).fetchone()
            return _pod_out(conn, row)
    finally:
        conn.close()


def get_pod(uid: str) -> PodOut:
    conn = _connect()
    try:
        with db.transaction(conn):
            row = conn.execute(_POD_SELECT + " WHERE p.uid = ?", (uid,)).fetchone()
            if row is None:
                raise NotFound(f"pod {uid!r} not found")
            return _pod_out(conn, row)
    finally:
        conn.close()


def list_pods(
    *, node: str | None = None, workload: str | None = None, state: str | None = None
) -> list[PodOut]:
    """List pods.  ``workload`` accepts the current name or any old name."""
    conn = _connect()
    try:
        with db.transaction(conn):
            clauses: list[str] = []
            params: list[Any] = []
            if node is not None:
                clauses.append("p.node = ?")
                params.append(node)
            if workload is not None:
                wl = _workload_by_name(conn, workload)
                if wl is None:
                    return []
                clauses.append("p.workload_id = ?")
                params.append(wl["id"])
            if state is not None:
                clauses.append("p.state = ?")
                params.append(state)
            sql = _POD_SELECT
            if clauses:
                sql += " WHERE " + " AND ".join(clauses)
            sql += " ORDER BY wn.name, p.created_at, p.uid"
            return [
                _pod_out(conn, row) for row in conn.execute(sql, params).fetchall()
            ]
    finally:
        conn.close()


def remove_pod(uid: str) -> PodOut:
    """Explicitly retire a pod (e.g. it was deleted out of band)."""
    conn = _connect()
    try:
        with db.transaction(conn, immediate=True):
            row = conn.execute("SELECT * FROM pods WHERE uid = ?", (uid,)).fetchone()
            if row is None:
                raise NotFound(f"pod {uid!r} not found")
            if row["state"] != REMOVED:
                ts = now_iso()
                conn.execute(
                    "UPDATE eviction_tasks SET status = 'aborted', updated_at = ?,"
                    " resolved_at = ?, result_note = 'pod_removed'"
                    " WHERE pod_uid = ? AND status = 'dispatched'",
                    (ts, ts, uid),
                )
                conn.execute(
                    "UPDATE pods SET state = 'removed', ready = 0, updated_at = ?,"
                    " retired_at = ? WHERE uid = ?",
                    (ts, ts, uid),
                )
            row = conn.execute(_POD_SELECT + " WHERE p.uid = ?", (uid,)).fetchone()
            return _pod_out(conn, row)
    finally:
        conn.close()


def report_readiness(uid: str, ready: bool, report_id: str | None) -> dict[str, Any]:
    conn = _connect()
    try:
        with db.transaction(conn, immediate=True):
            row = conn.execute(_POD_SELECT + " WHERE p.uid = ?", (uid,)).fetchone()
            if row is None:
                raise NotFound(f"pod {uid!r} not found")
            if report_id is not None:
                replay = _replay_report(conn, report_id, "readiness", uid)
                if replay is not None:
                    # Current pod state, stored decision.
                    replay["pod"] = _pod_out(conn, row).model_dump()
                    return replay
            if row["state"] != ACTIVE:
                # A removed or already-evicted pod must never be brought back
                # into the ready count by a stale report.
                payload = {
                    "pod": _pod_out(conn, row).model_dump(),
                    "applied": False,
                    "duplicate": False,
                    "note": "pod_not_active",
                }
                _store_report(conn, report_id, "readiness", uid, payload)
                return payload
            conn.execute(
                "UPDATE pods SET ready = ?, updated_at = ? WHERE uid = ?",
                (int(ready), now_iso(), uid),
            )
            row = conn.execute(_POD_SELECT + " WHERE p.uid = ?", (uid,)).fetchone()
            payload = {
                "pod": _pod_out(conn, row).model_dump(),
                "applied": True,
                "duplicate": False,
                "note": None,
            }
            _store_report(conn, report_id, "readiness", uid, payload)
            return payload
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Claims


def claim(node: str, limit: int) -> ClaimResponse:
    conn = _connect()
    try:
        with db.transaction(conn, immediate=True):
            _ensure_node(conn, node, draining=True)
            candidates = conn.execute(
                "SELECT p.*, wn.name AS workload_name FROM pods p"
                " JOIN workload_names wn"
                "   ON wn.workload_id = p.workload_id AND wn.is_current = 1"
                " WHERE p.node = ? AND p.state = 'active'"
                " ORDER BY wn.name, p.ready ASC, p.created_at, p.uid",
                (node,),
            ).fetchall()

            effective: dict[str, int] = {}
            floors: dict[str, int] = {}
            names: dict[str, str] = {}
            for row in candidates:
                wid = row["workload_id"]
                if wid not in effective:
                    wl = conn.execute(
                        "SELECT * FROM workloads WHERE id = ?", (wid,)
                    ).fetchone()
                    floors[wid] = wl["ready_floor"] if wl else 0
                    names[wid] = row["workload_name"]
                    effective[wid] = conn.execute(
                        "SELECT COUNT(*) AS n FROM pods p"
                        " WHERE p.workload_id = ? AND p.state = 'active' AND p.ready = 1"
                        "   AND NOT EXISTS ("
                        "     SELECT 1 FROM eviction_tasks t"
                        "     WHERE t.pod_uid = p.uid AND t.status = 'dispatched'"
                        "   )",
                        (wid,),
                    ).fetchone()["n"]

            ts = now_iso()
            open_by_pod = {
                r["pod_uid"]: r["id"]
                for r in conn.execute(
                    "SELECT id, pod_uid FROM eviction_tasks WHERE status = 'dispatched'"
                ).fetchall()
            }
            approved: list[ApprovedEviction] = []
            waiting: list[WaitingPod] = []
            for row in candidates:
                wid = row["workload_id"]
                open_id = open_by_pod.get(row["uid"])
                if open_id is not None:
                    waiting.append(
                        WaitingPod(
                            pod_uid=row["uid"],
                            workload=names[wid],
                            reason=OPEN_TASK_REASON,
                            detail={"task_id": open_id},
                            open_task_id=open_id,
                        )
                    )
                    continue
                if len(approved) >= limit:
                    waiting.append(
                        WaitingPod(
                            pod_uid=row["uid"],
                            workload=names[wid],
                            reason=LIMIT_REASON,
                            detail={"limit": limit},
                        )
                    )
                    continue
                if row["ready"]:
                    # Spending one ready replica must still leave the floor.
                    if effective[wid] - 1 < floors[wid]:
                        waiting.append(
                            WaitingPod(
                                pod_uid=row["uid"],
                                workload=names[wid],
                                reason=FLOOR_REASON,
                                detail={
                                    "effective_ready": effective[wid],
                                    "ready_floor": floors[wid],
                                },
                            )
                        )
                        continue
                    effective[wid] -= 1
                # A not-ready pod consumes no ready budget: evicting it cannot
                # push the workload below its floor.

                task_id = str(uuid.uuid4())
                conn.execute(
                    "INSERT INTO eviction_tasks(id, pod_uid, node, workload_id,"
                    " workload, status, created_at, updated_at)"
                    " VALUES (?, ?, ?, ?, ?, 'dispatched', ?, ?)",
                    (task_id, row["uid"], node, wid, names[wid], ts, ts),
                )
                approved.append(
                    ApprovedEviction(
                        task_id=task_id,
                        pod_uid=row["uid"],
                        node=node,
                        workload=names[wid],
                        dispatched_at=ts,
                    )
                )

            stats = _workload_stats(conn, floors.keys())
            return ClaimResponse(
                node=node,
                approved=approved,
                waiting=waiting,
                workloads=stats,
            )
    finally:
        conn.close()


def record_eviction_result(
    task_id: str, body: EvictionResultIn
) -> dict[str, Any]:
    conn = _connect()
    try:
        with db.transaction(conn, immediate=True):
            task = conn.execute(
                "SELECT * FROM eviction_tasks WHERE id = ?", (task_id,)
            ).fetchone()
            if task is None:
                raise NotFound(f"eviction task {task_id!r} not found")
            if body.report_id is not None:
                replay = _replay_report(conn, body.report_id, "eviction", task_id)
                if replay is not None:
                    # Current task and workload state, stored decision.
                    replay["task"] = _task_out(task).model_dump()
                    replay["workloads"] = [
                        w.model_dump()
                        for w in _workload_stats(conn, [task["workload_id"]])
                    ]
                    return replay

            workloads = _workload_stats(conn, [task["workload_id"]])
            if task["status"] != DISPATCHED:
                # Old report for an already-settled task: acknowledge, mutate
                # nothing (in particular, never touch a newer task/pod).
                payload = {
                    "task": _task_out(task).model_dump(),
                    "applied": False,
                    "duplicate": False,
                    "ignored_reason": "task_already_resolved",
                    "workloads": [w.model_dump() for w in workloads],
                }
                _store_report(conn, body.report_id, "eviction", task_id, payload)
                return payload

            pod = conn.execute(
                "SELECT * FROM pods WHERE uid = ?", (task["pod_uid"],)
            ).fetchone()
            ts = now_iso()
            new_status = "succeeded" if body.outcome == "succeeded" else "aborted"
            conn.execute(
                "UPDATE eviction_tasks SET status = ?, updated_at = ?,"
                " resolved_at = ?, result_note = ? WHERE id = ?",
                (new_status, ts, ts, body.note, task_id),
            )
            if pod is not None:
                if body.outcome == "succeeded":
                    # The pod is gone.  Only a ready *replacement* (a new
                    # incarnation) can add ready capacity back.
                    if pod["state"] == ACTIVE:
                        conn.execute(
                            "UPDATE pods SET state = 'evicted', ready = 0,"
                            " updated_at = ?, retired_at = ? WHERE uid = ?",
                            (ts, ts, pod["uid"]),
                        )
                    elif pod["state"] != REMOVED:
                        # Already retired; leave the terminal state alone.
                        conn.execute(
                            "UPDATE pods SET updated_at = ? WHERE uid = ?",
                            (ts, pod["uid"]),
                        )
                    # REMOVED pods stay removed: a late success must not
                    # resurrect them.
                else:
                    # Aborted: the pod was never evicted.  It returns to the
                    # count according to its *actual* current readiness
                    # (latest readiness report), which may have changed while
                    # the eviction was outstanding.
                    if pod["state"] == REMOVED:
                        pass  # stays removed
                    # active pod: closing the task is all that is needed;
                    # effective readiness is derived from ready + open tasks.

            task = conn.execute(
                "SELECT * FROM eviction_tasks WHERE id = ?", (task_id,)
            ).fetchone()
            payload = {
                "task": _task_out(task).model_dump(),
                "applied": True,
                "duplicate": False,
                "ignored_reason": None,
                "workloads": [
                    w.model_dump()
                    for w in _workload_stats(conn, [task["workload_id"]])
                ],
            }
            _store_report(conn, body.report_id, "eviction", task_id, payload)
            return payload
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Introspection


def list_tasks(
    *, status: str | None = None, node: str | None = None, workload: str | None = None
) -> list[EvictionTaskOut]:
    """List tasks.  ``workload`` matches the current name or any old name.

    Filtering by a name selects every task belonging to that workload, both
    tasks dispatched before the rename (which still display the old name) and
    tasks dispatched after it.
    """
    conn = _connect()
    try:
        with db.transaction(conn):
            clauses: list[str] = []
            params: list[Any] = []
            if status is not None:
                clauses.append("status = ?")
                params.append(status)
            if node is not None:
                clauses.append("node = ?")
                params.append(node)
            if workload is not None:
                wl = _workload_by_name(conn, workload)
                if wl is None:
                    return []
                clauses.append("workload_id = ?")
                params.append(wl["id"])
            sql = "SELECT * FROM eviction_tasks"
            if clauses:
                sql += " WHERE " + " AND ".join(clauses)
            sql += " ORDER BY created_at, id"
            return [_task_out(r) for r in conn.execute(sql, params).fetchall()]
    finally:
        conn.close()


def get_task(task_id: str) -> EvictionTaskOut | None:
    conn = _connect()
    try:
        row = conn.execute(
            "SELECT * FROM eviction_tasks WHERE id = ?", (task_id,)
        ).fetchone()
        return _task_out(row) if row else None
    finally:
        conn.close()


def status() -> StatusOut:
    conn = _connect()
    try:
        with db.transaction(conn):
            rows = conn.execute("SELECT * FROM workloads ORDER BY name").fetchall()
            open_tasks = conn.execute(
                "SELECT COUNT(*) AS n FROM eviction_tasks WHERE status = 'dispatched'"
            ).fetchone()["n"]
            return StatusOut(
                workloads=[_workload_out(conn, wl) for wl in rows],
                nodes=list_nodes(),
                open_tasks=open_tasks,
            )
    finally:
        conn.close()


def health() -> dict[str, str]:
    conn = _connect()
    try:
        conn.execute("SELECT 1").fetchone()
        return {"status": "ok", "database": str(db.db_path_from_env())}
    finally:
        conn.close()
