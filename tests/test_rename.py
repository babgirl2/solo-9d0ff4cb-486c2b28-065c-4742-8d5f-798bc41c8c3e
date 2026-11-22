"""Workload rename semantics: aliases, history, and atomicity."""

from __future__ import annotations

import concurrent.futures as cf
import sqlite3

from conftest import add_pod, claim, register_workload, settle


def rename(client, current: str, new: str):
    return client.post(f"/workloads/{current}/rename", json={"name": new})


def test_rename_returns_new_name_and_old_name_alias(client):
    register_workload(client, "web", 2)
    add_pod(client, "web-0", "n1", "web")

    resp = rename(client, "web", "web-v2")
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["name"] == "web-v2"
    assert body["previous_names"] == ["web"]
    assert body["active_total"] == 1

    # Both names resolve to the same workload and show the new name.
    for alias in ("web", "web-v2"):
        got = client.get(f"/workloads/{alias}").json()
        assert got["name"] == "web-v2"
        assert got["active_total"] == 1
        assert got["previous_names"] == ["web"]

    listed = client.get("/workloads").json()
    assert [w["name"] for w in listed] == ["web-v2"]


def test_old_and_new_names_share_floor_budget_and_counts(client):
    register_workload(client, "web", 2)
    for i in range(4):
        add_pod(client, f"web-{i}", "n1", "web")
    rename(client, "web", "frontend")

    # Setting the floor through either name hits the same workload.
    assert client.put("/workloads/web", json={"ready_floor": 3}).status_code == 200
    assert client.get("/workloads/frontend").json()["ready_floor"] == 3
    assert client.put("/workloads/frontend", json={"ready_floor": 2}).status_code == 200
    assert client.get("/workloads/web").json()["ready_floor"] == 2

    # One eviction budget: 4 ready, floor 2 -> exactly two approvals.
    first = claim(client, "n1", limit=10)
    assert len(first["approved"]) == 2
    assert {a["workload"] for a in first["approved"]} == {"frontend"}

    # A pod registered under the old name joins the same workload.
    add_pod(client, "web-extra", "n2", "web")
    assert client.get("/workloads/frontend").json()["active_total"] == 5

    # A pod registered under the new name does too.
    add_pod(client, "fe-extra", "n2", "frontend")
    assert client.get("/workloads/web").json()["active_total"] == 6

    # Filtering by either name selects the same pods.
    by_old = client.get("/pods", params={"workload": "web"}).json()
    by_new = client.get("/pods", params={"workload": "frontend"}).json()
    assert {p["uid"] for p in by_old} == {p["uid"] for p in by_new}
    assert len(by_old) == 6
    assert {p["workload"] for p in by_old} == {"frontend"}

    # The two extra ready pods raise capacity by two: the shared budget is now
    # 6 - floor(2) = 4 reservations, of which two already exist.
    second = claim(client, "n1", limit=10)
    assert len(second["approved"]) == 2
    wl = client.get("/workloads/web").json()
    assert wl["reserved"] == 4
    assert wl["effective_ready"] == 2


def test_pods_and_tasks_display_current_name_but_old_tasks_keep_history(client):
    register_workload(client, "web", 1)
    add_pod(client, "web-0", "n1", "web")
    add_pod(client, "web-1", "n1", "web")

    old_task = claim(client, "n1", limit=1)["approved"][0]
    assert old_task["workload"] == "web"

    rename(client, "web", "api")
    assert client.get("/pods/web-0").json()["workload"] == "api"

    # A task dispatched after the rename carries the new name.
    add_pod(client, "api-2", "n1", "web", ready=True)
    new_task = claim(client, "n1", limit=1)["approved"][0]
    assert new_task["workload"] == "api"

    # The pre-rename task keeps its dispatched name and settles normally.
    assert client.get(f"/drain/tasks/{old_task['task_id']}").json()["workload"] == "web"
    done = settle(client, old_task["task_id"], "succeeded")
    assert done["applied"] is True
    assert done["task"]["workload"] == "web"
    assert done["task"]["status"] == "succeeded"
    # Settlement accounting is by identity, so it lands on the renamed workload.
    assert done["workloads"][0]["name"] == "api"

    # Listing by either name returns both tasks.
    for name in ("web", "api"):
        tasks = client.get("/drain/tasks", params={"workload": name}).json()
        assert {t["task_id"] for t in tasks} == {
            old_task["task_id"],
            new_task["task_id"],
        }


def test_tasks_survive_rename_and_settle_with_report_idempotency(client):
    register_workload(client, "web", 0)
    add_pod(client, "web-0", "n1", "web")
    task = claim(client, "n1")["approved"][0]
    rename(client, "web", "renamed")

    first = settle(client, task["task_id"], "aborted", report_id="r-1")
    assert first["applied"] is True
    replay = settle(client, task["task_id"], "aborted", report_id="r-1")
    assert replay["duplicate"] is True
    assert replay["task"]["workload"] == "web"
    assert replay["workloads"][0]["name"] == "renamed"


def test_rename_rejects_current_and_historical_names(client):
    register_workload(client, "web", 0)
    rename(client, "web", "web-v2")

    # Target is the current name.
    assert rename(client, "web-v2", "web-v2").status_code == 409
    # Target is a historical name.
    r = rename(client, "web-v2", "web")
    assert r.status_code == 409

    # A different workload cannot take either name either.
    register_workload(client, "db", 0)
    assert rename(client, "db", "web").status_code == 409
    assert rename(client, "db", "web-v2").status_code == 409

    # And a brand-new workload cannot register a handed-out name as current.
    assert client.put("/workloads/web", json={"ready_floor": 9}).status_code == 200
    assert client.get("/workloads/web-v2").json()["ready_floor"] == 9


def test_rename_chain_keeps_every_alias(client):
    register_workload(client, "a", 1)
    add_pod(client, "p1", "n1", "a")
    assert rename(client, "a", "b").status_code == 200
    assert rename(client, "b", "c").status_code == 200
    # A rename is initiated from the *current* name, not from an old alias.
    assert rename(client, "a", "c2").status_code == 409
    assert rename(client, "c", "c2").status_code == 200

    wl = client.get("/workloads/c").json()
    assert wl["name"] == "c2"
    assert wl["previous_names"] == ["c", "b", "a"]  # newest first
    for alias in ("a", "b", "c", "c2"):
        assert client.get(f"/workloads/{alias}").json()["name"] == "c2"
    assert add_pod(client, "p2", "n1", "a") is None
    assert client.get("/workloads/c2").json()["active_total"] == 2


def test_failed_rename_leaves_registration_and_tasks_usable(client):
    register_workload(client, "web", 1)
    add_pod(client, "web-0", "n1", "web")
    add_pod(client, "web-1", "n1", "web")
    task = claim(client, "n1")["approved"][0]

    assert rename(client, "nope", "whatever").status_code == 404
    assert rename(client, "web", "web").status_code == 409
    register_workload(client, "other", 0)
    assert rename(client, "web", "other").status_code == 409

    assert client.get("/workloads/web").json()["name"] == "web"
    pod = client.get(f"/pods/{task['pod_uid']}").json()
    assert pod["open_task_id"] == task["task_id"]
    done = settle(client, task["task_id"], "aborted")
    assert done["applied"] is True
    assert done["workloads"][0]["name"] == "web"
    assert client.get("/workloads/web").json()["reserved"] == 0


def test_concurrent_registration_through_old_and_new_names_is_one_workload(client):
    """Old agents register under the old name while new ones use the new name."""
    register_workload(client, "web", 0)
    rename(client, "web", "frontend")

    def register(i: int) -> None:
        name = "web" if i % 2 == 0 else "frontend"
        r = client.put(
            f"/pods/uid-{i}",
            json={"uid": f"uid-{i}", "node": "n1", "workload": name, "ready": True},
        )
        assert r.status_code == 200, r.text

    with cf.ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(register, range(64)))

    wl = client.get("/workloads/frontend").json()
    assert wl["name"] == "frontend"
    assert wl["active_total"] == 64
    # Exactly one current name row, so no split workload was created.
    conn = sqlite3.connect(client.db_path)
    try:
        rows = conn.execute(
            "SELECT workload_id, COUNT(*) FROM workload_names"
            " GROUP BY workload_id"
        ).fetchall()
    finally:
        conn.close()
    assert rows == [(rows[0][0], 2)]


def test_concurrent_claim_and_rename_share_one_budget(client):
    register_workload(client, "web", 2)
    for i in range(6):
        add_pod(client, f"web-{i}", "n1", "web")

    claims: list[dict] = []

    def do_claim(_: int) -> None:
        claims.append(claim(client, "n1", limit=10))

    with cf.ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(do_claim, i) for i in range(4)]
        futures.append(pool.submit(rename, client, "web", "frontend"))
        for f in futures:
            f.result()

    approved = [a for c in claims for a in c["approved"]]
    # 6 ready pods, floor 2: never more than 4 approved in total.
    assert len({a["pod_uid"] for a in approved}) == len(approved) <= 4
    wl = client.get("/workloads/frontend").json()
    assert wl["effective_ready"] >= 2
    assert wl["reserved"] == len(approved)
    assert wl["name"] == "frontend"


def test_rename_and_alias_survive_restart(client, monkeypatch):
    import sys

    from fastapi.testclient import TestClient

    register_workload(client, "web", 1)
    add_pod(client, "web-0", "n1", "web")
    add_pod(client, "web-1", "n1", "web")
    task = claim(client, "n1", limit=1)["approved"][0]
    rename(client, "web", "frontend")
    client.close()

    for name in list(sys.modules):
        if name == "app" or name.startswith("app."):
            del sys.modules[name]
    monkeypatch.setenv("DRAIN_DB_PATH", str(client.db_path))
    from app.main import app

    with TestClient(app) as fresh:
        for alias in ("web", "frontend"):
            wl = fresh.get(f"/workloads/{alias}").json()
            assert wl["name"] == "frontend"
            assert wl["previous_names"] == ["web"]
            assert wl["reserved"] == 1
        # The pre-rename task still carries its dispatched name and settles.
        done = settle(fresh, task["task_id"], "aborted")
        assert done["applied"] is True
        assert done["task"]["workload"] == "web"
        assert done["workloads"][0]["name"] == "frontend"
        # The old name is still a permanent alias after the restart.
        assert rename(fresh, "frontend", "web").status_code == 409
