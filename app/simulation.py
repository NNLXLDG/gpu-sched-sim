from __future__ import annotations

import random
from collections.abc import Iterable
from dataclasses import asdict, dataclass

from app.scheduler import NodeSpec, Policy, ScheduleResult, TaskSpec, simulate


@dataclass(frozen=True, slots=True)
class BenchmarkConfig:
    n_tasks: int = 2000
    seed: int = 2026
    nodes: int = 3
    gpus_per_node: int = 4
    training_fraction: float = 0.15
    mean_interarrival: float = 5.8
    training_duration: tuple[int, int] = (45, 75)
    eval_duration: tuple[int, int] = (5, 15)


def five_task_scenario() -> tuple[list[NodeSpec], list[TaskSpec]]:
    """Reproduce the resume's five-task reservation/backfill example.

    One 4-GPU node. Two 1-GPU jobs occupy two cards from minute 0 to 20.
    A 4-GPU training job arrives at minute 1 and needs the whole node, so it
    heads the queue until minute 20. Two 1-GPU evals arrive at minute 2.
    FIFO holds them behind the training job; reservation+backfill runs them
    immediately on the two free cards without moving the reserved start.
    """

    nodes = [NodeSpec("node-1", 4)]
    tasks = [
        TaskSpec("A", 0, 1, 20, "eval"),
        TaskSpec("B", 0, 1, 20, "eval"),
        TaskSpec("C", 1, 4, 15, "training"),
        TaskSpec("D", 2, 1, 1, "eval"),
        TaskSpec("E", 2, 1, 1, "eval"),
    ]
    return nodes, tasks


def generate_benchmark(config: BenchmarkConfig | None = None) -> tuple[list[NodeSpec], list[TaskSpec]]:
    """Generate a reproducible workload with chunky 4-GPU training and light evals."""

    config = config or BenchmarkConfig()
    rng = random.Random(config.seed)
    nodes = [NodeSpec(f"node-{index + 1}", config.gpus_per_node) for index in range(config.nodes)]
    tasks: list[TaskSpec] = []
    arrival = 0.0
    for index in range(config.n_tasks):
        arrival += max(0.0, rng.expovariate(1.0 / config.mean_interarrival))
        if rng.random() < config.training_fraction:
            gpu_count = config.gpus_per_node
            duration = rng.randint(*config.training_duration)
            task_type = "training"
            prefix = "train"
        else:
            gpu_count = 1
            duration = rng.randint(*config.eval_duration)
            task_type = "eval"
            prefix = "eval"
        tasks.append(
            TaskSpec(
                task_id=f"{prefix}-{index + 1:04d}",
                arrival_time=round(arrival, 2),
                gpu_count=gpu_count,
                duration=duration,
                task_type=task_type,
            )
        )
    return nodes, tasks


def run_schedules(
    nodes: list[NodeSpec],
    tasks: list[TaskSpec],
    policies: Iterable[Policy],
) -> list[ScheduleResult]:
    return [simulate(policy, nodes, tasks) for policy in policies]


def benchmark_result(
    config: BenchmarkConfig | None = None,
    policies: Iterable[Policy] = tuple(Policy),
) -> dict:
    config = config or BenchmarkConfig()
    nodes, tasks = generate_benchmark(config)
    results = run_schedules(nodes, tasks, policies)
    return {
        "config": {
            **asdict(config),
            "training_duration": list(config.training_duration),
            "eval_duration": list(config.eval_duration),
        },
        "nodes": [asdict(node) for node in nodes],
        "results": [result.to_dict() for result in results],
    }
