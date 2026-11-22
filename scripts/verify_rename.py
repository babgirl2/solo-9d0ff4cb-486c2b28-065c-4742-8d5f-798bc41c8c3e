#!/usr/bin/env python3
"""Workload-rename integration check against a real (multi-worker) server.

    python scripts/verify_rename.py --base http://127.0.0.1:8030

It exercises the three requested interleavings:

1. dispatch a task **before** the rename,
2. rename, then register pods concurrently through the **old and new names**,
3. report the **pre-rename task** after the rename (and dispatch a new one).

Everything must share one ready count and one eviction budget, tasks keep the
name they were dispatched under, and old names remain valid aliases.

Run against a fresh database.  Exit code 0 means every check held.
"""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import sys

import httpx

FAILURES: list[str] = []


def check(condition: bool, message: str) -> None:
    if not condition:
        FAILURES.append(message)
        print(f"  FAIL {message}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://127.0.0.1:8030")
    ap.add_argument("--pods", type=int, default=16)
    ap.add_argument("--threads", type=int, default=16)
    args = ap.parse_args()

    with httpx.Client(base_url=args.base, timeout=30.0) as c:
        # ---- pre-rename registration + dispatch ----------------------------
        c.put("/workloads/web", json={"ready_floor": 2}).raise_for_status()
        for i in range(4):
            uid = f"web-{i}"
            c.put(
                f"/pods/{uid}",
                json={"uid": uid, "node": "n1", "workload": "web", "ready": True},
            ).raise_for_status()
        first = c.post("/drain/claims", json={"node": "n1", "limit": 10}).json()
        check(len(first["approved"]) == 2, f"pre-rename approved {first['approved']}")
        old_task = first["approved"][0]
        check(old_task["workload"] == "web", "pre-rename task lost dispatched name")
        print(f"pre-rename dispatch: task {old_task['task_id'][:8]} workload=web")
        print(f"  effective_ready={first['workloads'][0]['effective_ready']}")

        # ---- rename -------------------------------------------------------
        r = c.post("/workloads/web/rename", json={"name": "frontend"})
        check(r.status_code == 200, f"rename failed: {r.status_code} {r.text}")
        renamed = r.json()
        check(renamed["name"] == "frontend", "rename did not return new name")
        check(renamed["previous_names"] == ["web"], "previous_names missing web")
        check(renamed["reserved"] == 2, "rename changed the reservation count")

        for alias in ("web", "frontend"):
            wl = c.get(f"/workloads/{alias}").json()
            check(wl["name"] == "frontend", f"alias {alias} shows {wl['name']}")
            check(wl["reserved"] == 2, f"alias {alias} lost reservations")
        pods = c.get("/pods", params={"workload": "web"}).json()
        check(len(pods) == 4, f"old-name pod filter returned {len(pods)}")
        check(all(p["workload"] == "frontend" for p in pods), "pods show old name")
        print("rename: web -> frontend; old name still resolves, pods show frontend")

        # ---- concurrent registration through old and new names -----------
        def register(i: int) -> None:
            name = "web" if i % 2 == 0 else "frontend"
            uid = f"agent-{i}"
            resp = c.put(
                f"/pods/{uid}",
                json={"uid": uid, "node": "n2", "workload": name, "ready": True},
            )
            check(resp.status_code == 200, f"register {name} -> {resp.status_code}")
            # Reading through the other name must see the same workload.
            other = "frontend" if name == "web" else "web"
            read = c.get(f"/workloads/{other}").json()
            check(read["name"] == "frontend", "concurrent registration split identity")

        with cf.ThreadPoolExecutor(max_workers=args.threads) as pool:
            list(pool.map(register, range(args.pods)))
        wl = c.get("/workloads/web").json()
        check(
            wl["active_total"] == 4 + args.pods,
            f"active_total={wl['active_total']} after concurrent registration",
        )
        print(f"concurrent registration: {args.pods} pods via web/frontend,"
              f" active_total={wl['active_total']}")

        # ---- report the pre-rename task after the rename ------------------
        done = c.post(
            f"/drain/tasks/{old_task['task_id']}/result",
            json={"outcome": "succeeded", "report_id": "pre-rename-report"},
        ).json()
        check(done["applied"] is True, "pre-rename task did not settle")
        check(done["task"]["workload"] == "web", "settled task rewrote its name")
        check(done["task"]["status"] == "succeeded", "task status not succeeded")
        check(
            done["workloads"][0]["name"] == "frontend",
            "settlement did not land on renamed workload",
        )
        replay = c.post(
            f"/drain/tasks/{old_task['task_id']}/result",
            json={"outcome": "aborted", "report_id": "pre-rename-report"},
        ).json()
        check(replay["duplicate"] is True, "idempotent replay lost after rename")
        print("post-rename report: pre-rename task settled, history name kept")

        # ---- post-rename dispatch + shared budget -------------------------
        second = c.post("/drain/claims", json={"node": "n1", "limit": 10}).json()
        check(
            all(a["workload"] == "frontend" for a in second["approved"]),
            "post-rename dispatch does not show the new name",
        )
        wl = c.get("/workloads/frontend").json()
        check(wl["effective_ready"] >= 2, f"floor violated: {wl['effective_ready']}")
        # One pre-rename task is still open; the new approvals add to it.
        expected_reserved = 1 + len(second["approved"])
        check(
            wl["reserved"] == expected_reserved,
            f"reserved={wl['reserved']} != {expected_reserved}",
        )
        print(f"post-rename dispatch: {len(second['approved'])} approved,"
              f" effective_ready={wl['effective_ready']}, reserved={wl['reserved']}")

    if FAILURES:
        print(f"\n{len(FAILURES)} failure(s)")
        return 1
    print("\nall rename invariants held")
    return 0


if __name__ == "__main__":
    sys.exit(main())
