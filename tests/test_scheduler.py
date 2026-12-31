from __future__ import annotations

import pytest

from app.scheduler import (
    NodeSpec,
    Policy,
    ScheduleError,
    TaskSpec,
    percentile,
    simulate,
)
from app.simulation import BenchmarkConfig, five_task_scenario, generate_benchmark


def test_five_task_fifo_blocks_small_jobs():
    nodes, tasks = five_task_scenario()
    result = simulate(Policy.FIFO, nodes, tasks)
    start = {task.task_id: task.start_time for task in result.tasks}
    assert start["C"] == 20
    assert start["D"] == 35
    assert start["E"] == 35
    assert result.metrics.p95_queue == 33
    assert not any(task.reserved for task in result.tasks)


def test_five_task_reservation_keeps_head_start_and_backfills_evals():
    nodes, tasks = five_task_scenario()
    result = simulate(Policy.RESERVATION_BACKFILL, nodes, tasks)
    start = {task.task_id: task.start_time for task in result.tasks}
    assert start["C"] == 20
    assert start["D"] == 2
    assert start["E"] == 2
    assert next(task for task in result.tasks if task.task_id == "D").queue_time == 0
    assert result.metrics.p95_queue < 33
    assert {task.task_id for task in result.tasks if task.reserved} == {"C"}


def test_greedy_and_reservation_differ_on_4gpu_p95():
    nodes, tasks = generate_benchmark(BenchmarkConfig(n_tasks=2000, seed=2026))
    fifo = simulate(Policy.FIFO, nodes, tasks)
    greedy = simulate(Policy.GREEDY_BACKFILL, nodes, tasks)
    reservation = simulate(Policy.RESERVATION_BACKFILL, nodes, tasks)
    # These are the real measured values of the documented benchmark workload.
    assert fifo.metrics.p95_queue == pytest.approx(48.5)
    assert reservation.metrics.p95_queue == pytest.approx(40.88)
    assert greedy.metrics.p95_by_gpu_count["4"] == pytest.approx(55.83)
    assert reservation.metrics.p95_by_gpu_count["4"] == pytest.approx(46.87)
    # Reservation protects the 4-GPU tail, while greedy backfill helps the
    # light 1-GPU jobs more aggressively.
    assert reservation.metrics.p95_queue < fifo.metrics.p95_queue
    assert reservation.metrics.p95_by_gpu_count["4"] < greedy.metrics.p95_by_gpu_count["4"]
    assert greedy.metrics.p95_queue < reservation.metrics.p95_queue
    assert not any(task.reserved for task in fifo.tasks)
    assert not any(task.reserved for task in greedy.tasks)
    assert any(task.reserved for task in reservation.tasks)


def test_all_policies_complete_every_task_on_three_nodes():
    nodes, tasks = generate_benchmark(BenchmarkConfig(n_tasks=120, seed=7))
    for policy in Policy:
        result = simulate(policy, nodes, tasks)
        assert len(result.tasks) == 120
        assert all(task.start_time >= task.arrival_time for task in result.tasks)
        assert all(len(task.gpu_indices) == task.gpu_count for task in result.tasks)
        assert all(task.node_id in {node.node_id for node in nodes} for task in result.tasks)


def test_multigpu_task_never_spans_nodes():
    nodes = [NodeSpec("n1", 2), NodeSpec("n2", 2)]
    tasks = [TaskSpec("a", 0, 2, 10), TaskSpec("b", 0, 2, 10), TaskSpec("c", 1, 2, 5)]
    for policy in Policy:
        result = simulate(policy, nodes, tasks)
        for task in result.tasks:
            assert len(set(task.gpu_indices)) == task.gpu_count
            assert all(0 <= gpu < 2 for gpu in task.gpu_indices)


def test_percentile_and_validation():
    assert percentile([1, 2, 3, 4, 5], 50) == 3
    assert percentile([1, 2, 3, 4, 5], 95) == 5
    with pytest.raises(ScheduleError):
        simulate(Policy.FIFO, [], [])
    with pytest.raises(ScheduleError):
        simulate(
            Policy.FIFO,
            [NodeSpec("n1", 2)],
            [TaskSpec("too-big", 0, 3, 1)],
        )
