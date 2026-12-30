from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor

import pytest

from app.control import (
    OFFLINE,
    QUARANTINED,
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

    def attempt(task_id: str) -> str:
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
