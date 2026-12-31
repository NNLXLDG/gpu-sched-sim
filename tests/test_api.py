from __future__ import annotations

from pathlib import Path

from fastapi.testclient import TestClient

from app.main import create_app


def _client(tmp_path: Path) -> TestClient:
    return TestClient(create_app(db_path=tmp_path / "api.db", start_monitor=False))


def test_health_five_task_and_benchmark(tmp_path):
    with _client(tmp_path) as client:
        assert client.get("/api/health").json()["status"] == "ok"
        five = client.get("/api/scenarios/five-task").json()
        response = client.post(
            "/api/simulate",
            json={
                "nodes": 1,
                "gpus_per_node": 4,
                "tasks": [{**task, "arrival_time": task["arrival_time"], "gpu_count": task["gpu_count"], "duration": task["duration"], "task_type": task["task_type"]} for task in five["tasks"]],
            },
        )
        assert response.status_code == 200
        results = {item["policy"]: item for item in response.json()["results"]}
        assert next(task for task in results["fifo"]["tasks"] if task["task_id"] == "D")["start_time"] == 35
        assert next(task for task in results["reservation_backfill"]["tasks"] if task["task_id"] == "D")["start_time"] == 2
        assert next(task for task in results["reservation_backfill"]["tasks"] if task["task_id"] == "C")["reserved"] is True
        assert not any(task["reserved"] for task in results["fifo"]["tasks"])
        benchmark = client.post("/api/benchmark", json={})
        assert benchmark.status_code == 200
        benchmark_body = benchmark.json()
        metrics = {item["policy"]: item["metrics"] for item in benchmark_body["results"]}
        assert metrics["fifo"]["p95_queue"] == 48.5
        assert metrics["greedy_backfill"]["p95_by_gpu_count"]["4"] == 55.83
        assert metrics["reservation_backfill"]["p95_by_gpu_count"]["4"] == 46.87
        assert benchmark_body["elapsed_ms"] >= 0
        assert all(item["elapsed_ms"] >= 0 for item in benchmark_body["results"])


def test_control_plane_heartbeat_quarantine_restart_and_stale_callback(tmp_path):
    with _client(tmp_path) as client:
        node = client.get("/api/control/state").json()["nodes"][0]
        node_id = node["node_id"]
        created = client.post(
            "/api/control/tasks",
            json={"task_id": "api-task", "gpu_count": 2, "duration": 30, "allocate": True},
        )
        assert created.status_code == 200
        task = created.json()["task"]
        old_instance = task["instance_id"]
        old_version = task["execution_version"]
        old_generation = task["execution_version"]
        current = client.get("/api/control/state").json()
        current_node = next(item for item in current["nodes"] if item["node_id"] == node_id)
        # the task may have landed on any READY node; inspect its node.
        node_id = next(item["node_id"] for item in current["nodes"] if item["node_id"] == task["node_id"])
        current_node = next(item for item in current["nodes"] if item["node_id"] == node_id)
        old_instance = current_node["instance_id"]
        old_generation = current_node["generation"]

        stop_ack_while_ready = client.post(
            f"/api/control/nodes/{node_id}/stop-ack",
            json={"instance_id": old_instance, "generation": old_generation},
        )
        assert stop_ack_while_ready.status_code == 409

        assert client.post(f"/api/control/nodes/{node_id}/fail").status_code == 200
        assert next(item for item in client.get("/api/control/state").json()["nodes"] if item["node_id"] == node_id)["status"] == "QUARANTINED"
        quarantined_heartbeat = client.post(
            f"/api/control/nodes/{node_id}/heartbeat",
            json={"instance_id": old_instance, "generation": old_generation},
        )
        assert quarantined_heartbeat.status_code == 200
        assert quarantined_heartbeat.json()["accepted"] is False
        mismatched_heartbeat = client.post(
            f"/api/control/nodes/{node_id}/heartbeat",
            json={"instance_id": old_instance, "generation": old_generation + 1},
        )
        assert mismatched_heartbeat.status_code == 409
        ack = client.post(
            f"/api/control/nodes/{node_id}/stop-ack",
            json={"instance_id": old_instance, "generation": old_generation},
        )
        assert ack.status_code == 200
        assert ack.json()["requeued_tasks"] == 1
        restarted = client.post(f"/api/control/nodes/{node_id}/restart", json={})
        assert restarted.status_code == 200
        new_generation = restarted.json()["node"]["generation"]
        assert new_generation == old_generation + 1
        stale = client.post(
            "/api/control/tasks/api-task/complete",
            json={"instance_id": old_instance, "execution_version": old_version},
        )
        assert stale.status_code == 409
