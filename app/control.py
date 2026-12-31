from __future__ import annotations

import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any

READY = "READY"
QUARANTINED = "QUARANTINED"
OFFLINE = "OFFLINE"
QUEUED = "QUEUED"
RUNNING = "RUNNING"
SUCCEEDED = "SUCCEEDED"
FAILED = "FAILED"
REQUEUED = "REQUEUED"


class ControlError(RuntimeError):
    pass


class NotFound(ControlError):
    pass


class Conflict(ControlError):
    pass


class CapacityError(ControlError):
    pass


class StaleInstance(ControlError):
    pass


class StaleCallback(ControlError):
    pass


class ControlDB:
    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            str(self.path), timeout=10.0, isolation_level=None, check_same_thread=False
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA busy_timeout = 10000")
        return connection

    def _init_schema(self) -> None:
        connection = self._connect()
        try:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("PRAGMA synchronous = NORMAL")
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS nodes (
                    node_id TEXT PRIMARY KEY,
                    gpu_count INTEGER NOT NULL,
                    status TEXT NOT NULL,
                    instance_id TEXT NOT NULL,
                    generation INTEGER NOT NULL,
                    last_heartbeat REAL NOT NULL,
                    offline_at REAL
                );

                CREATE TABLE IF NOT EXISTS tasks (
                    task_id TEXT PRIMARY KEY,
                    task_type TEXT NOT NULL DEFAULT 'eval',
                    arrival_time REAL NOT NULL,
                    gpu_count INTEGER NOT NULL,
                    duration REAL NOT NULL,
                    status TEXT NOT NULL,
                    node_id TEXT,
                    instance_id TEXT,
                    execution_version INTEGER NOT NULL DEFAULT 0,
                    scheduled_start REAL,
                    scheduled_end REAL,
                    result TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );

                CREATE TABLE IF NOT EXISTS gpu_leases (
                    lease_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    node_id TEXT NOT NULL,
                    gpu_index INTEGER NOT NULL,
                    execution_version INTEGER NOT NULL,
                    acquired_at REAL NOT NULL,
                    released_at REAL,
                    active INTEGER NOT NULL DEFAULT 1
                );

                CREATE UNIQUE INDEX IF NOT EXISTS uq_active_gpu
                ON gpu_leases(node_id, gpu_index) WHERE active = 1;

                CREATE TABLE IF NOT EXISTS task_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT,
                    node_id TEXT,
                    event_type TEXT NOT NULL,
                    ts REAL NOT NULL,
                    detail TEXT
                );
                """
            )
        finally:
            connection.close()

    @contextmanager
    def _transaction(self):
        connection = self._connect()
        connection.execute("BEGIN IMMEDIATE")
        try:
            yield connection
            connection.execute("COMMIT")
        except Exception:
            connection.execute("ROLLBACK")
            raise
        finally:
            connection.close()

    def _read(self, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
        connection = self._connect()
        try:
            return [dict(row) for row in connection.execute(sql, params).fetchall()]
        finally:
            connection.close()

    @staticmethod
    def _event(connection: sqlite3.Connection, event_type: str, now: float, *, task_id=None, node_id=None, detail=None) -> None:
        connection.execute(
            "INSERT INTO task_events(task_id, node_id, event_type, ts, detail) VALUES (?, ?, ?, ?, ?)",
            (
                task_id,
                node_id,
                event_type,
                now,
                json.dumps(detail, ensure_ascii=False) if detail is not None else None,
            ),
        )

    def reset(self, *, node_count: int = 3, gpus_per_node: int = 4, now: float | None = None) -> list[dict[str, Any]]:
        if node_count <= 0 or gpus_per_node <= 0:
            raise ValueError("node_count and gpus_per_node must be positive")
        now = time.time() if now is None else now
        with self._transaction() as connection:
            connection.execute("DELETE FROM gpu_leases")
            connection.execute("DELETE FROM tasks")
            connection.execute("DELETE FROM task_events")
            connection.execute("DELETE FROM nodes")
            for index in range(node_count):
                node_id = f"node-{index + 1}"
                instance_id = f"{node_id}-inst-1"
                connection.execute(
                    "INSERT INTO nodes(node_id, gpu_count, status, instance_id, generation, last_heartbeat, offline_at) VALUES (?, ?, ?, ?, ?, ?, NULL)",
                    (node_id, gpus_per_node, READY, instance_id, 1, now),
                )
        return self.snapshot()["nodes"]

    def ensure_default_nodes(self, *, node_count: int = 3, gpus_per_node: int = 4, now: float | None = None) -> None:
        existing = self._read("SELECT COUNT(*) AS count FROM nodes")[0]["count"]
        if existing == 0:
            self.reset(node_count=node_count, gpus_per_node=gpus_per_node, now=now)

    def snapshot(self) -> dict[str, Any]:
        nodes = self._read("SELECT * FROM nodes ORDER BY node_id")
        tasks = self._read("SELECT * FROM tasks ORDER BY created_at, task_id")
        leases = self._read(
            "SELECT task_id, node_id, gpu_index, execution_version, acquired_at FROM gpu_leases WHERE active = 1 ORDER BY node_id, gpu_index"
        )
        by_task: dict[str, list[dict[str, Any]]] = {}
        for lease in leases:
            by_task.setdefault(lease["task_id"], []).append(lease)
        for task in tasks:
            task["gpus"] = by_task.get(task["task_id"], [])
            task["node_gpu_count"] = None
        usage: dict[str, int] = {node["node_id"]: 0 for node in nodes}
        for lease in leases:
            usage[lease["node_id"]] = usage.get(lease["node_id"], 0) + 1
        for node in nodes:
            node["used_gpus"] = usage.get(node["node_id"], 0)
            node["free_gpus"] = node["gpu_count"] - node["used_gpus"]
        return {"nodes": nodes, "tasks": tasks, "leases": leases}

    def heartbeat(
        self, node_id: str, instance_id: str, generation: int, *, now: float
    ) -> dict[str, Any]:
        with self._transaction() as connection:
            node = connection.execute(
                "SELECT * FROM nodes WHERE node_id = ?", (node_id,)
            ).fetchone()
            if node is None:
                raise NotFound(f"Node not found: {node_id}")
            if node["instance_id"] != instance_id or node["generation"] != generation:
                raise StaleInstance(
                    "Heartbeat does not match the current node instance"
                )
            if node["status"] == QUARANTINED:
                return {"accepted": False, "status": QUARANTINED}
            if node["status"] != READY:
                raise StaleInstance(f"Node is {node['status']}")
            updated = connection.execute(
                """
                UPDATE nodes SET last_heartbeat = ?
                 WHERE node_id = ? AND instance_id = ? AND generation = ? AND status = ?
                """,
                (now, node_id, instance_id, generation, READY),
            )
            if updated.rowcount != 1:
                raise StaleInstance("Node instance changed before heartbeat")
            self._event(connection, "HEARTBEAT", now, node_id=node_id)
        return {"accepted": True, "status": READY}

    def fail_node(self, node_id: str, *, now: float, reason: str = "manual") -> None:
        with self._transaction() as connection:
            node = connection.execute(
                "SELECT * FROM nodes WHERE node_id = ?", (node_id,)
            ).fetchone()
            if node is None:
                raise NotFound(f"Node not found: {node_id}")
            if node["status"] == OFFLINE:
                raise Conflict("Node is offline")
            updated = connection.execute(
                """
                UPDATE nodes SET status = ?
                 WHERE node_id = ? AND status = ? AND instance_id = ? AND generation = ?
                """,
                (
                    QUARANTINED,
                    node_id,
                    node["status"],
                    node["instance_id"],
                    node["generation"],
                ),
            )
            if updated.rowcount != 1:
                raise Conflict("Node state changed before quarantine")
            self._event(
                connection,
                "NODE_QUARANTINED",
                now,
                node_id=node_id,
                detail={"reason": reason},
            )

    def quarantine_stale_nodes(self, *, now: float, timeout: float) -> list[str]:
        cutoff = now - timeout
        with self._transaction() as connection:
            stale = connection.execute(
                """
                SELECT node_id, last_heartbeat FROM nodes
                 WHERE status = ? AND last_heartbeat < ?
                 ORDER BY node_id
                """,
                (READY, cutoff),
            ).fetchall()
            quarantined: list[str] = []
            for row in stale:
                node_id = row["node_id"]
                updated = connection.execute(
                    """
                    UPDATE nodes SET status = ?
                     WHERE node_id = ? AND status = ? AND last_heartbeat = ?
                    """,
                    (QUARANTINED, node_id, READY, row["last_heartbeat"]),
                )
                if updated.rowcount != 1:
                    continue
                quarantined.append(node_id)
                self._event(
                    connection,
                    "NODE_HEARTBEAT_TIMEOUT",
                    now,
                    node_id=node_id,
                    detail={"timeout_seconds": timeout},
                )
            return quarantined

    def stop_ack(
        self, node_id: str, instance_id: str, generation: int, *, now: float
    ) -> dict[str, Any]:
        with self._transaction() as connection:
            node = connection.execute(
                "SELECT * FROM nodes WHERE node_id = ?", (node_id,)
            ).fetchone()
            if node is None:
                raise NotFound(f"Node not found: {node_id}")
            if node["instance_id"] != instance_id or node["generation"] != generation:
                raise StaleInstance(
                    "Stop acknowledgement does not match the current node instance"
                )
            if node["status"] == OFFLINE:
                return {"requeued_tasks": 0, "status": OFFLINE}
            if node["status"] != QUARANTINED:
                raise Conflict(
                    "Node must be quarantined before the old instance can be stopped"
                )
            node_updated = connection.execute(
                """
                UPDATE nodes SET status = ?, offline_at = ?
                 WHERE node_id = ? AND status = ? AND instance_id = ? AND generation = ?
                """,
                (OFFLINE, now, node_id, QUARANTINED, instance_id, generation),
            )
            if node_updated.rowcount != 1:
                raise Conflict("Node state changed before stop acknowledgement")
            running = connection.execute(
                "SELECT task_id FROM tasks WHERE node_id = ? AND instance_id = ? AND status = ?",
                (node_id, instance_id, RUNNING),
            ).fetchall()
            connection.execute(
                "UPDATE gpu_leases SET active = 0, released_at = ? WHERE node_id = ? AND active = 1",
                (now, node_id),
            )
            requeued = 0
            for row in running:
                task_id = row["task_id"]
                task_updated = connection.execute(
                    """
                    UPDATE tasks SET status = ?, node_id = NULL, instance_id = NULL,
                           scheduled_start = NULL, scheduled_end = NULL, updated_at = ?
                     WHERE task_id = ? AND node_id = ? AND instance_id = ? AND status = ?
                    """,
                    (REQUEUED, now, task_id, node_id, instance_id, RUNNING),
                )
                if task_updated.rowcount != 1:
                    raise Conflict("Task state changed before stop acknowledgement")
                requeued += 1
                self._event(
                    connection,
                    "TASK_REQUEUED_AFTER_STOP_ACK",
                    now,
                    task_id=task_id,
                    node_id=node_id,
                )
            self._event(
                connection,
                "NODE_OFFLINE",
                now,
                node_id=node_id,
                detail={"requeued_tasks": requeued},
            )
        return {"requeued_tasks": requeued, "status": OFFLINE}

    def restart_node(
        self,
        node_id: str,
        *,
        now: float,
        new_instance_id: str | None = None,
        gpu_count: int | None = None,
    ) -> dict[str, Any]:
        with self._transaction() as connection:
            node = connection.execute(
                "SELECT * FROM nodes WHERE node_id = ?", (node_id,)
            ).fetchone()
            if node is None:
                raise NotFound(f"Node not found: {node_id}")
            if node["status"] != OFFLINE:
                raise Conflict(
                    "Node must be offline before a new instance can be registered"
                )
            generation = int(node["generation"]) + 1
            instance_id = new_instance_id or f"{node_id}-inst-{generation}"
            gpu_count = gpu_count or int(node["gpu_count"])
            updated = connection.execute(
                """
                UPDATE nodes SET status = ?, instance_id = ?, generation = ?, gpu_count = ?,
                       last_heartbeat = ?, offline_at = NULL
                 WHERE node_id = ? AND status = ? AND instance_id = ? AND generation = ?
                """,
                (
                    READY,
                    instance_id,
                    generation,
                    gpu_count,
                    now,
                    node_id,
                    OFFLINE,
                    node["instance_id"],
                    node["generation"],
                ),
            )
            if updated.rowcount != 1:
                raise Conflict("Node state changed before restart")
            self._event(
                connection,
                "NODE_RESTARTED",
                now,
                node_id=node_id,
                detail={
                    "instance_id": instance_id,
                    "generation": generation,
                    "gpu_count": gpu_count,
                },
            )
            return dict(
                connection.execute(
                    "SELECT * FROM nodes WHERE node_id = ?", (node_id,)
                ).fetchone()
            )

    def create_task(
        self,
        *,
        task_id: str | None,
        gpu_count: int,
        duration: float,
        task_type: str = "eval",
        arrival_time: float = 0.0,
        now: float | None = None,
    ) -> dict[str, Any]:
        if gpu_count <= 0 or duration <= 0 or arrival_time < 0:
            raise ValueError("gpu_count and duration must be positive; arrival_time must be non-negative")
        now = time.time() if now is None else now
        task_id = task_id or f"task-{uuid.uuid4().hex[:10]}"
        with self._transaction() as connection:
            try:
                connection.execute(
                    "INSERT INTO tasks(task_id, task_type, arrival_time, gpu_count, duration, status, execution_version, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)",
                    (task_id, task_type, arrival_time, gpu_count, duration, QUEUED, now, now),
                )
            except sqlite3.IntegrityError as exc:
                raise Conflict(f"Task already exists: {task_id}") from exc
            self._event(connection, "TASK_CREATED", now, task_id=task_id)
        return self._task(task_id)

    def _task(self, task_id: str) -> dict[str, Any]:
        found = self._read("SELECT * FROM tasks WHERE task_id = ?", (task_id,))
        if not found:
            raise NotFound(f"Task not found: {task_id}")
        task = found[0]
        task["gpus"] = self._read(
            "SELECT node_id, gpu_index, execution_version, acquired_at FROM gpu_leases WHERE task_id = ? AND active = 1 ORDER BY gpu_index",
            (task_id,),
        )
        return task

    def allocate_task(self, task_id: str, *, now: float | None = None) -> dict[str, Any]:
        now = time.time() if now is None else now
        allocated = False
        with self._transaction() as connection:
            task_row = connection.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if task_row is None:
                raise NotFound(f"Task not found: {task_id}")
            task = dict(task_row)
            if task["status"] not in {QUEUED, REQUEUED}:
                raise Conflict(f"Task is {task['status']}, not queued")
            if task["gpu_count"] > max(
                [row["gpu_count"] for row in connection.execute("SELECT gpu_count FROM nodes")]
                or [0]
            ):
                raise CapacityError("Task requests more GPUs than any node provides")
            for node in connection.execute(
                "SELECT * FROM nodes WHERE status = ? ORDER BY node_id", (READY,)
            ).fetchall():
                used = {
                    row["gpu_index"]
                    for row in connection.execute(
                        "SELECT gpu_index FROM gpu_leases WHERE node_id = ? AND active = 1",
                        (node["node_id"],),
                    ).fetchall()
                }
                free = [gpu for gpu in range(node["gpu_count"]) if gpu not in used]
                if len(free) < task["gpu_count"]:
                    continue
                chosen = free[: task["gpu_count"]]
                version = int(task["execution_version"]) + 1
                connection.execute(
                    "UPDATE tasks SET status = ?, node_id = ?, instance_id = ?, execution_version = ?, scheduled_start = ?, scheduled_end = ?, result = NULL, updated_at = ? WHERE task_id = ?",
                    (
                        RUNNING,
                        node["node_id"],
                        node["instance_id"],
                        version,
                        now,
                        now + float(task["duration"]),
                        now,
                        task_id,
                    ),
                )
                for gpu in chosen:
                    connection.execute(
                        "INSERT INTO gpu_leases(task_id, node_id, gpu_index, execution_version, acquired_at, active) VALUES (?, ?, ?, ?, ?, 1)",
                        (task_id, node["node_id"], gpu, version, now),
                    )
                self._event(
                    connection,
                    "TASK_ALLOCATED",
                    now,
                    task_id=task_id,
                    node_id=node["node_id"],
                    detail={"gpu_indices": chosen, "execution_version": version},
                )
                allocated = True
                break
        if not allocated:
            raise CapacityError("No READY node has enough free GPUs for this task")
        return self._task(task_id)

    def complete_task(
        self,
        task_id: str,
        *,
        instance_id: str,
        execution_version: int,
        now: float | None = None,
        result: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        now = time.time() if now is None else now
        with self._transaction() as connection:
            row = connection.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if row is None:
                raise NotFound(f"Task not found: {task_id}")
            task = dict(row)
            if (
                task["status"] != RUNNING
                or task["instance_id"] != instance_id
                or int(task["execution_version"]) != int(execution_version)
            ):
                raise StaleCallback("Rejected completion from a stale task instance or version")
            node = connection.execute(
                "SELECT instance_id FROM nodes WHERE node_id = ?", (task["node_id"],)
            ).fetchone()
            if node is None or node["instance_id"] != instance_id:
                raise StaleCallback("Rejected completion from a retired node instance")
            connection.execute(
                """
                UPDATE gpu_leases SET active = 0, released_at = ?
                 WHERE task_id = ? AND execution_version = ? AND active = 1
                """,
                (now, task_id, execution_version),
            )
            connection.execute(
                "UPDATE tasks SET status = ?, result = ?, updated_at = ? WHERE task_id = ?",
                (
                    SUCCEEDED,
                    json.dumps(result or {}, ensure_ascii=False),
                    now,
                    task_id,
                ),
            )
            self._event(
                connection,
                "TASK_COMPLETED",
                now,
                task_id=task_id,
                node_id=task["node_id"],
                detail={"execution_version": execution_version},
            )
        return self._task(task_id)

    def dispatch_queued(self, *, now: float | None = None) -> list[dict[str, Any]]:
        now = time.time() if now is None else now
        task_ids = [
            row["task_id"]
            for row in self._read(
                "SELECT task_id FROM tasks WHERE status IN (?, ?) ORDER BY arrival_time, created_at, task_id",
                (QUEUED, REQUEUED),
            )
        ]
        allocated: list[dict[str, Any]] = []
        for task_id in task_ids:
            try:
                allocated.append(self.allocate_task(task_id, now=now))
            except CapacityError:
                break
        return allocated

    def events(self, *, limit: int = 50) -> list[dict[str, Any]]:
        return self._read(
            "SELECT * FROM task_events ORDER BY id DESC LIMIT ?", (limit,)
        )
