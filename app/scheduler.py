from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from enum import Enum


class Policy(str, Enum):
    FIFO = "fifo"
    GREEDY_BACKFILL = "greedy_backfill"
    RESERVATION_BACKFILL = "reservation_backfill"


@dataclass(frozen=True, slots=True)
class NodeSpec:
    node_id: str
    gpu_count: int


@dataclass(frozen=True, slots=True)
class TaskSpec:
    task_id: str
    arrival_time: float
    gpu_count: int
    duration: float
    task_type: str = "eval"


@dataclass(slots=True)
class TaskSchedule:
    task_id: str
    task_type: str
    arrival_time: float
    gpu_count: int
    duration: float
    node_id: str
    gpu_indices: list[int]
    start_time: float
    end_time: float
    queue_time: float
    reserved: bool = False


@dataclass(slots=True)
class ScheduleMetrics:
    p50_queue: float
    p95_queue: float
    mean_queue: float
    max_queue: float
    makespan: float
    gpu_utilization: float
    p95_by_gpu_count: dict[str, float] = field(default_factory=dict)
    mean_by_gpu_count: dict[str, float] = field(default_factory=dict)


@dataclass(slots=True)
class ScheduleResult:
    policy: str
    nodes: list[NodeSpec]
    tasks: list[TaskSchedule]
    metrics: ScheduleMetrics

    def to_dict(self) -> dict:
        return {
            "policy": self.policy,
            "nodes": [asdict(node) for node in self.nodes],
            "tasks": [asdict(task) for task in self.tasks],
            "metrics": asdict(self.metrics),
        }


class ScheduleError(RuntimeError):
    pass


def percentile(values: Iterable[float], p: float) -> float:
    ordered = sorted(float(value) for value in values)
    if not ordered:
        return 0.0
    if not 0 <= p <= 100:
        raise ValueError("percentile must be between 0 and 100")
    rank = max(1, math.ceil((p / 100.0) * len(ordered)))
    return ordered[rank - 1]


def validate_inputs(nodes: list[NodeSpec], tasks: list[TaskSpec]) -> None:
    if not nodes:
        raise ScheduleError("At least one node is required")
    if len({node.node_id for node in nodes}) != len(nodes):
        raise ScheduleError("node_id values must be unique")
    if any(node.gpu_count <= 0 for node in nodes):
        raise ScheduleError("Each node needs at least one GPU")
    max_gpu = max(node.gpu_count for node in nodes)
    seen: set[str] = set()
    for task in tasks:
        if task.task_id in seen:
            raise ScheduleError(f"Duplicate task_id: {task.task_id}")
        seen.add(task.task_id)
        if task.gpu_count <= 0:
            raise ScheduleError(f"Task {task.task_id} must request at least one GPU")
        if task.gpu_count > max_gpu:
            raise ScheduleError(
                f"Task {task.task_id} requests {task.gpu_count} GPUs, more than any node provides"
            )
        if task.duration <= 0:
            raise ScheduleError(f"Task {task.task_id} duration must be positive")
        if task.arrival_time < 0:
            raise ScheduleError(f"Task {task.task_id} arrival time must be non-negative")


class _Engine:
    def __init__(self, nodes: list[NodeSpec], tasks: list[TaskSpec], policy: Policy) -> None:
        self.nodes = list(nodes)
        self.node_by_id = {node.node_id: node for node in nodes}
        self.policy = policy
        self.tasks = list(tasks)
        # Arrival order; input order breaks ties deterministically.
        self.arrivals = sorted(
            enumerate(tasks), key=lambda pair: (pair[1].arrival_time, pair[0])
        )
        self.arrival_cursor = 0
        self.waiting: list[TaskSpec] = []
        self.schedules: dict[str, TaskSchedule] = {}
        self.running: set[str] = set()
        self.reservations: dict[str, TaskSchedule] = {}
        self.gpu_busy: dict[str, list[list[tuple[float, float, str]]]] = {
            node.node_id: [[] for _ in range(node.gpu_count)] for node in nodes
        }

    # ---------- resource helpers ----------
    def _gpu_free_for(self, node_id: str, gpu: int, start: float, end: float) -> bool:
        return all(
            not (busy_start < end and busy_end > start)
            for busy_start, busy_end, _ in self.gpu_busy[node_id][gpu]
        )

    def _free_gpus_for(
        self, node_id: str, gpu_count: int, start: float, end: float
    ) -> list[int] | None:
        free = [
            gpu
            for gpu in range(len(self.gpu_busy[node_id]))
            if self._gpu_free_for(node_id, gpu, start, end)
        ]
        return free[:gpu_count] if len(free) >= gpu_count else None

    def _record(
        self,
        task: TaskSpec,
        node_id: str,
        gpu_indices: list[int],
        start: float,
        *,
        mode: str,
    ) -> TaskSchedule:
        end = start + task.duration
        schedule = TaskSchedule(
            task_id=task.task_id,
            task_type=task.task_type,
            arrival_time=task.arrival_time,
            gpu_count=task.gpu_count,
            duration=task.duration,
            node_id=node_id,
            gpu_indices=list(gpu_indices),
            start_time=start,
            end_time=end,
            queue_time=max(0.0, start - task.arrival_time),
            reserved=mode == "reserve",
        )
        for gpu in gpu_indices:
            self.gpu_busy[node_id][gpu].append((start, end, task.task_id))
        self.schedules[task.task_id] = schedule
        if mode == "reserve":
            self.reservations[task.task_id] = schedule
        elif mode == "run":
            self.running.add(task.task_id)
        return schedule

    def _try_start_now(self, task: TaskSpec, now: float) -> TaskSchedule | None:
        for node in self.nodes:
            gpus = self._free_gpus_for(node.node_id, task.gpu_count, now, now + task.duration)
            if gpus is not None:
                return self._record(task, node.node_id, gpus, now, mode="run")
        return None

    def _earliest_start_on_node(
        self, node: NodeSpec, task: TaskSpec, not_before: float
    ) -> float | None:
        candidates = {not_before}
        for gpu in self.gpu_busy[node.node_id]:
            for _, end, _ in gpu:
                if end > not_before:
                    candidates.add(end)
        for candidate in sorted(candidates):
            if self._free_gpus_for(
                node.node_id, task.gpu_count, candidate, candidate + task.duration
            ) is not None:
                return candidate
        return None

    def _reserve_head(self, task: TaskSpec, now: float) -> TaskSchedule:
        best: tuple[float, int, NodeSpec] | None = None
        for index, node in enumerate(self.nodes):
            start = self._earliest_start_on_node(node, task, now)
            if start is None:
                continue
            candidate = (start, index, node)
            if best is None or candidate[:2] < best[:2]:
                best = candidate
        if best is None:
            raise ScheduleError(f"Task {task.task_id} cannot be placed on any node")
        start, _, node = best
        gpus = self._free_gpus_for(node.node_id, task.gpu_count, start, start + task.duration)
        if gpus is None:
            raise ScheduleError(f"Could not reserve GPUs for task {task.task_id}")
        return self._record(task, node.node_id, gpus, start, mode="reserve")

    # ---------- policy schedulers ----------
    def _schedule_fifo(self, now: float) -> None:
        while self.waiting:
            if self._try_start_now(self.waiting[0], now) is None:
                break
            self.waiting.pop(0)

    def _schedule_greedy(self, now: float) -> None:
        index = 0
        while index < len(self.waiting):
            if self._try_start_now(self.waiting[index], now) is not None:
                self.waiting.pop(index)
            else:
                index += 1

    def _backfill_after_head(self, now: float) -> None:
        index = 1
        while index < len(self.waiting):
            task = self.waiting[index]
            if task.task_id in self.reservations:
                index += 1
                continue
            if self._try_start_now(task, now) is not None:
                self.waiting.pop(index)
            else:
                index += 1

    def _schedule_reservation(self, now: float) -> None:
        while self.waiting:
            head = self.waiting[0]
            if head.task_id in self.reservations:
                self._backfill_after_head(now)
                return
            if self._try_start_now(head, now) is not None:
                self.waiting.pop(0)
                continue
            self._reserve_head(head, now)
            self._backfill_after_head(now)
            return

    def _finish_running(self, now: float) -> None:
        self.running = {
            task_id for task_id in self.running if self.schedules[task_id].end_time > now
        }
        # Past intervals can never conflict with a future placement. Dropping them
        # keeps both immediate-fit checks and "earliest start" searches O(active).
        for gpu_intervals in self.gpu_busy.values():
            for index, intervals in enumerate(gpu_intervals):
                if intervals:
                    gpu_intervals[index] = [
                        interval for interval in intervals if interval[1] > now
                    ]

    def _activate_reservations(self, now: float) -> None:
        for task_id in list(self.reservations):
            if self.reservations[task_id].start_time <= now:
                del self.reservations[task_id]
                self.running.add(task_id)
                self.waiting = [task for task in self.waiting if task.task_id != task_id]

    def _add_arrivals(self, now: float) -> None:
        while self.arrival_cursor < len(self.arrivals):
            _, task = self.arrivals[self.arrival_cursor]
            if task.arrival_time > now:
                break
            self.waiting.append(task)
            self.arrival_cursor += 1

    def _next_event_time(self) -> float | None:
        candidates: list[float] = []
        if self.arrival_cursor < len(self.arrivals):
            candidates.append(self.arrivals[self.arrival_cursor][1].arrival_time)
        if self.running:
            candidates.append(min(self.schedules[tid].end_time for tid in self.running))
        if self.reservations:
            candidates.append(min(item.start_time for item in self.reservations.values()))
        return min(candidates) if candidates else None

    def run(self) -> ScheduleResult:
        while True:
            now = self._next_event_time()
            if now is None:
                break
            self._finish_running(now)
            self._activate_reservations(now)
            self._add_arrivals(now)
            if self.policy is Policy.FIFO:
                self._schedule_fifo(now)
            elif self.policy is Policy.GREEDY_BACKFILL:
                self._schedule_greedy(now)
            else:
                self._schedule_reservation(now)
            if not self.running and not self.reservations and not self.waiting and self.arrival_cursor >= len(self.arrivals):
                break
        if len(self.schedules) != len(self.tasks):
            missing = sorted(task.task_id for task in self.tasks if task.task_id not in self.schedules)
            raise ScheduleError(f"Unscheduled tasks remain: {missing[:10]}")
        ordered = sorted(
            self.schedules.values(), key=lambda item: (item.start_time, item.task_id)
        )
        metrics = compute_metrics(self.nodes, ordered)
        return ScheduleResult(
            policy=self.policy.value,
            nodes=list(self.nodes),
            tasks=ordered,
            metrics=metrics,
        )


def compute_metrics(nodes: list[NodeSpec], schedules: list[TaskSchedule]) -> ScheduleMetrics:
    if not schedules:
        return ScheduleMetrics(
            p50_queue=0.0,
            p95_queue=0.0,
            mean_queue=0.0,
            max_queue=0.0,
            makespan=0.0,
            gpu_utilization=0.0,
        )
    waits = [item.queue_time for item in schedules]
    makespan = max(item.end_time for item in schedules)
    total_gpus = sum(node.gpu_count for node in nodes)
    busy_gpu_minutes = sum(item.duration * item.gpu_count for item in schedules)
    utilization = busy_gpu_minutes / (total_gpus * makespan) if makespan > 0 else 0.0
    grouped: dict[int, list[float]] = defaultdict(list)
    for item in schedules:
        grouped[item.gpu_count].append(item.queue_time)
    return ScheduleMetrics(
        p50_queue=round(percentile(waits, 50), 2),
        p95_queue=round(percentile(waits, 95), 2),
        mean_queue=round(sum(waits) / len(waits), 2),
        max_queue=round(max(waits), 2),
        makespan=round(makespan, 2),
        gpu_utilization=round(utilization, 4),
        p95_by_gpu_count={
            str(gpu_count): round(percentile(values, 95), 2)
            for gpu_count, values in sorted(grouped.items())
        },
        mean_by_gpu_count={
            str(gpu_count): round(sum(values) / len(values), 2)
            for gpu_count, values in sorted(grouped.items())
        },
    )


def simulate(
    policy: Policy,
    nodes: list[NodeSpec],
    tasks: list[TaskSpec],
) -> ScheduleResult:
    validate_inputs(nodes, tasks)
    return _Engine(nodes, tasks, policy).run()
