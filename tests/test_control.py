from __future__ import annotations

import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from app.control import (
    OFFLINE,
    QUARANTINED,
    QUEUED,
    READY,
    REQUEUED,
    RUNNING,
    SUCCEEDED,
    CapacityError,
    ControlDB,
    StaleCallback,
    StaleInstance,
)


def _task(db: ControlDB, task_id: str, gpu_count: int = 1, duration: float = 30, now: float = 0):
    return db.create_task(
        task_id=task_id,
        gpu_count=gpu_count,
        duration=duration,
        now=now,
    )


def test_atomic_multigpu_allocation_rolls_back_partial_leases(tmp_path):
    db = ControlDB(tmp_path / "scheduler.db")
    db.reset(node_count=1, gpus_per_node=4, now=0)
    _task(db, "occupier", gpu_count=2, now=0)
    db.allocate_task("occupier", now=0)
    _task(db, "needs-four", gpu_count=4, now=0)
    with pytest.raises(CapacityError):
        db.allocate_task("needs-four", now=0)
    state = db.snapshot()
    assert next(task for task in state["tasks"] if task["task_id"] == "needs-four")["status"] == "QUEUED"
    assert len(state["leases"]) == 2
    assert all(lease["task_id"] == "occupier" for lease in state["leases"])


def test_only_one_of_twelve_threads_gets_last_gpu(tmp_path):
    db = ControlDB(tmp_path / "scheduler.db")
    db.reset(node_count=1, gpus_per_node=1, now=0)
    for index in range(12):
        _task(db, f"t-{index}", now=0)
    barrier = threading.Barrier(12)

    def attempt(task_id: str) -> str:
        barrier.wait(timeout=5)
        try:
            db.allocate_task(task_id, now=0)
            return "allocated"
        except CapacityError:
            return "queued"

    with ThreadPoolExecutor(max_workers=12) as executor:
        results = list(executor.map(attempt, [f"t-{index}" for index in range(12)]))
    assert results.count("allocated") == 1
    assert results.count("queued") == 11
    state = db.snapshot()
    assert len(state["leases"]) == 1
    winners = [task for task in state["tasks"] if task["status"] == RUNNING]
    assert len(winners) == 1
    assert len(winners[0]["gpus"]) == 1


def test_mid_transaction_lease_insert_failure_rolls_back_task_and_leases(tmp_path):
    db = ControlDB(tmp_path / "scheduler.db")
    db.reset(node_count=1, gpus_per_node=4, now=0)
    _task(db, "faulty", gpu_count=3, now=0)

    # Fail the second lease insert inside allocate_task. The task update and the
    # first lease insert happen earlier in the same transaction and must vanish.
    raw = sqlite3.connect(str(db.path))
    try:
        raw.execute(
            """
            CREATE TRIGGER fail_second_lease
            BEFORE INSERT ON gpu_leases
            WHEN NEW.task_id = 'faulty' AND NEW.gpu_index = 1
            BEGIN
                SELECT RAISE(ABORT, 'injected lease insert failure');
            END;
            """
        )
        raw.commit()
    finally:
        raw.close()

    with pytest.raises(sqlite3.IntegrityError):
        db.allocate_task("faulty", now=0)

    state = db.snapshot()
    task = next(item for item in state["tasks"] if item["task_id"] == "faulty")
    assert task["status"] == QUEUED
    assert task["execution_version"] == 0
    assert task["node_id"] is None
    assert task["instance_id"] is None
    assert task["gpus"] == []
    assert state["leases"] == []
    assert state["nodes"][0]["free_gpus"] == 4


def test_heartbeat_timeout_quarantines_without_early_requeue(tmp_path):
    db = ControlDB(tmp_path / "scheduler.db")
    db.reset(node_count=1, gpus_per_node=4, now=1000)
    _task(db, "task-1", gpu_count=2, now=1000)
    task = db.allocate_task("task-1", now=1000)
    node = db.snapshot()["nodes"][0]
    instance_id, generation = node["instance_id"], node["generation"]
    assert db.quarantine_stale_nodes(now=1031, timeout=30) == ["node-1"]
    state = db.snapshot()
    assert state["nodes"][0]["status"] == QUARANTINED
    # No stop acknowledgement yet: leases and RUNNING status must remain.
    assert state["tasks"][0]["status"] == RUNNING
    assert len(state["leases"]) == 2
    assert task["execution_version"] == 1
    heartbeat = db.heartbeat("node-1", instance_id, generation, now=1032)
    assert heartbeat == {"accepted": False, "status": QUARANTINED}


def test_heartbeat_and_timeout_sweep_serialize_without_stale_quarantine(tmp_path):
    db = ControlDB(tmp_path / "scheduler.db")

    def race_once() -> dict[str, object]:
        barrier = threading.Barrier(2)
        outcome: dict[str, object] = {}

        def beat() -> None:
            barrier.wait(timeout=5)
            outcome["heartbeat"] = db.heartbeat("node-1", "node-1-inst-1", 1, now=31)

        def sweep() -> None:
            barrier.wait(timeout=5)
            outcome["swept"] = db.quarantine_stale_nodes(now=31, timeout=30)

        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(beat), executor.submit(sweep)]
            for future in futures:
                future.result()
        return outcome

    for _ in range(30):
        db.reset(node_count=1, gpus_per_node=4, now=0)
        outcome = race_once()
        node = db.snapshot()["nodes"][0]
        heartbeat = outcome["heartbeat"]
        assert isinstance(heartbeat, dict)
        # If the fresh heartbeat commits first, the sweep must not quarantine.
        # If the sweep wins, the later heartbeat must be rejected; the old
        # read-then-write implementation could report accepted=True while the
        # node ended up QUARANTINED.
        if heartbeat["accepted"]:
            assert node["status"] == READY
        else:
            assert node["status"] == QUARANTINED


def test_stop_ack_requeues_then_new_instance_rejects_old_callbacks(tmp_path):
    db = ControlDB(tmp_path / "scheduler.db")
    db.reset(node_count=1, gpus_per_node=4, now=1000)
    _task(db, "task-1", gpu_count=2, now=1000)
    old = db.allocate_task("task-1", now=1000)
    old_instance = old["instance_id"]
    old_version = old["execution_version"]
    old_generation = db.snapshot()["nodes"][0]["generation"]

    db.fail_node("node-1", now=1001)
    result = db.stop_ack("node-1", old_instance, old_generation, now=1002)
    assert result["requeued_tasks"] == 1
    state = db.snapshot()
    assert state["nodes"][0]["status"] == OFFLINE
    assert state["tasks"][0]["status"] == REQUEUED
    assert state["leases"] == []

    new_node = db.restart_node("node-1", now=1003)
    assert new_node["status"] == READY
    assert new_node["generation"] == old_generation + 1
    assert new_node["instance_id"] != old_instance
    with pytest.raises(StaleInstance):
        db.heartbeat("node-1", old_instance, old_generation, now=1004)

    reallocated = db.allocate_task("task-1", now=1005)
    assert reallocated["status"] == RUNNING
    assert reallocated["instance_id"] == new_node["instance_id"]
    assert reallocated["execution_version"] > old_version

    with pytest.raises(StaleCallback):
        db.complete_task(
            "task-1",
            instance_id=old_instance,
            execution_version=old_version,
            now=1006,
        )
    completed = db.complete_task(
        "task-1",
        instance_id=reallocated["instance_id"],
        execution_version=reallocated["execution_version"],
        now=1006,
    )
    assert completed["status"] == SUCCEEDED
    assert db.snapshot()["leases"] == []


def test_complete_releases_all_gpu_leases(tmp_path):
    db = ControlDB(tmp_path / "scheduler.db")
    db.reset(node_count=2, gpus_per_node=4, now=0)
    _task(db, "multi", gpu_count=4, now=0)
    running = db.allocate_task("multi", now=0)
    assert len(running["gpus"]) == 4
    done = db.complete_task(
        "multi",
        instance_id=running["instance_id"],
        execution_version=running["execution_version"],
        now=1,
    )
    assert done["status"] == SUCCEEDED
    assert db.snapshot()["leases"] == []


def test_complete_only_releases_leases_for_matching_execution_version(tmp_path):
    db = ControlDB(tmp_path / "scheduler.db")
    db.reset(node_count=1, gpus_per_node=4, now=0)
    _task(db, "multi", gpu_count=2, now=0)
    running = db.allocate_task("multi", now=0)

    # Simulate an active lease belonging to another execution version for the
    # same task. A completion callback must only release its own version.
    raw = sqlite3.connect(str(db.path))
    try:
        raw.execute(
            """
            INSERT INTO gpu_leases(
                task_id, node_id, gpu_index, execution_version, acquired_at, active
            ) VALUES (?, ?, ?, ?, ?, 1)
            """,
            ("multi", "node-1", 2, 999, 0),
        )
        raw.commit()
    finally:
        raw.close()

    done = db.complete_task(
        "multi",
        instance_id=running["instance_id"],
        execution_version=running["execution_version"],
        now=1,
    )
    assert done["status"] == SUCCEEDED
    leases = db.snapshot()["leases"]
    assert [(lease["gpu_index"], lease["execution_version"]) for lease in leases] == [
        (2, 999)
    ]
