from __future__ import annotations

import time
from dataclasses import asdict

from fastapi import APIRouter, Request

from app import config
from app.control import (
    CapacityError,
    ControlDB,
)
from app.scheduler import NodeSpec, TaskSpec, simulate
from app.schemas import (
    BenchmarkRequest,
    CompleteRequest,
    ControlResetRequest,
    ControlTaskRequest,
    HeartbeatRequest,
    RestartRequest,
    SimulationRequest,
    StopAckRequest,
)
from app.simulation import BenchmarkConfig, five_task_scenario, generate_benchmark

router = APIRouter(prefix="/api")


@router.get("/health")
def health() -> dict:
    return {
        "status": "ok",
        "service": "gpu-task-scheduler",
        "heartbeat_timeout_seconds": config.HEARTBEAT_TIMEOUT_SECONDS,
        "heartbeat_check_interval_seconds": config.HEARTBEAT_CHECK_INTERVAL_SECONDS,
    }


@router.get("/scenarios/five-task")
def five_task() -> dict:
    nodes, tasks = five_task_scenario()
    return {
        "name": "five-task-reservation-demo",
        "nodes": [asdict(node) for node in nodes],
        "tasks": [asdict(task) for task in tasks],
    }


@router.post("/simulate")
def run_simulation(request: SimulationRequest) -> dict:
    nodes = [
        NodeSpec(f"node-{index + 1}", request.gpus_per_node)
        for index in range(request.nodes)
    ]
    tasks = [
        TaskSpec(
            task_id=task.task_id or f"task-{index + 1}",
            arrival_time=task.arrival_time,
            gpu_count=task.gpu_count,
            duration=task.duration,
            task_type=task.task_type,
        )
        for index, task in enumerate(request.tasks)
    ]
    results = []
    for policy in request.policies:
        result = simulate(policy, nodes, tasks)
        results.append(result.to_dict())
    return {
        "nodes": [asdict(node) for node in nodes],
        "input": {
            "task_count": len(tasks),
            "node_count": request.nodes,
            "gpus_per_node": request.gpus_per_node,
        },
        "results": results,
    }


@router.post("/benchmark")
def run_benchmark(request: BenchmarkRequest) -> dict:
    if request.training_max < request.training_min:
        raise ValueError("training_max must be >= training_min")
    if request.eval_max < request.eval_min:
        raise ValueError("eval_max must be >= eval_min")
    bench_config = BenchmarkConfig(
        n_tasks=request.n_tasks,
        seed=request.seed,
        nodes=request.nodes,
        gpus_per_node=request.gpus_per_node,
        training_fraction=request.training_fraction,
        mean_interarrival=request.mean_interarrival,
        training_duration=(request.training_min, request.training_max),
        eval_duration=(request.eval_min, request.eval_max),
    )
    nodes, tasks = generate_benchmark(bench_config)
    results = []
    replay_started = time.perf_counter()
    for policy in request.policies:
        started = time.perf_counter()
        result = simulate(policy, nodes, tasks)
        results.append(
            {
                "policy": result.policy,
                "metrics": asdict(result.metrics),
                "elapsed_ms": round((time.perf_counter() - started) * 1000, 2),
            }
        )
    elapsed_ms = round((time.perf_counter() - replay_started) * 1000, 2)
    return {
        "config": {
            "n_tasks": request.n_tasks,
            "seed": request.seed,
            "nodes": request.nodes,
            "gpus_per_node": request.gpus_per_node,
            "training_fraction": request.training_fraction,
            "mean_interarrival": request.mean_interarrival,
            "training_duration": [request.training_min, request.training_max],
            "eval_duration": [request.eval_min, request.eval_max],
        },
        "elapsed_ms": elapsed_ms,
        "results": results,
    }


@router.get("/control/state")
def control_state(request: Request) -> dict:
    database: ControlDB = request.app.state.db
    return database.snapshot() | {"events": database.events(limit=40)}


@router.post("/control/reset")
def control_reset(body: ControlResetRequest, request: Request) -> dict:
    database: ControlDB = request.app.state.db
    nodes = database.reset(
        node_count=body.node_count,
        gpus_per_node=body.gpus_per_node,
        now=time.time(),
    )
    return {"nodes": nodes, "state": database.snapshot(), "events": database.events(limit=40)}


@router.post("/control/nodes/{node_id}/heartbeat")
def node_heartbeat(node_id: str, body: HeartbeatRequest, request: Request) -> dict:
    database: ControlDB = request.app.state.db
    return database.heartbeat(
        node_id, body.instance_id, body.generation, now=time.time()
    )


@router.post("/control/nodes/{node_id}/fail")
def node_fail(node_id: str, request: Request) -> dict:
    database: ControlDB = request.app.state.db
    database.fail_node(node_id, now=time.time(), reason="manual-simulation")
    return {"node_id": node_id, "state": database.snapshot()["nodes"]}


@router.post("/control/nodes/{node_id}/stop-ack")
def node_stop_ack(node_id: str, body: StopAckRequest, request: Request) -> dict:
    database: ControlDB = request.app.state.db
    result = database.stop_ack(
        node_id, body.instance_id, body.generation, now=time.time()
    )
    return result | {"state": database.snapshot()}


@router.post("/control/nodes/{node_id}/restart")
def node_restart(node_id: str, body: RestartRequest, request: Request) -> dict:
    database: ControlDB = request.app.state.db
    node = database.restart_node(
        node_id,
        now=time.time(),
        new_instance_id=body.new_instance_id,
        gpu_count=body.gpu_count,
    )
    return {"node": node, "state": database.snapshot()}


@router.post("/control/check-timeouts")
def control_check_timeouts(request: Request) -> dict:
    database: ControlDB = request.app.state.db
    stale = database.quarantine_stale_nodes(
        now=time.time(), timeout=config.HEARTBEAT_TIMEOUT_SECONDS
    )
    return {"quarantined": stale, "state": database.snapshot()}


@router.post("/control/tasks")
def create_control_task(body: ControlTaskRequest, request: Request) -> dict:
    database: ControlDB = request.app.state.db
    task = database.create_task(
        task_id=body.task_id,
        gpu_count=body.gpu_count,
        duration=body.duration,
        task_type=body.task_type,
        arrival_time=body.arrival_time,
        now=time.time(),
    )
    allocated = False
    if body.allocate:
        try:
            task = database.allocate_task(task["task_id"], now=time.time())
            allocated = True
        except CapacityError:
            allocated = False
    return {"task": task, "allocated": allocated, "state": database.snapshot()}


@router.post("/control/dispatch")
def dispatch_control_tasks(request: Request) -> dict:
    database: ControlDB = request.app.state.db
    allocated = database.dispatch_queued(now=time.time())
    return {"allocated": allocated, "state": database.snapshot()}


@router.post("/control/tasks/{task_id}/allocate")
def allocate_control_task(task_id: str, request: Request) -> dict:
    database: ControlDB = request.app.state.db
    task = database.allocate_task(task_id, now=time.time())
    return {"task": task, "state": database.snapshot()}


@router.post("/control/tasks/{task_id}/complete")
def complete_control_task(task_id: str, body: CompleteRequest, request: Request) -> dict:
    database: ControlDB = request.app.state.db
    task = database.complete_task(
        task_id,
        instance_id=body.instance_id,
        execution_version=body.execution_version,
        result=body.result,
        now=time.time(),
    )
    return {"task": task, "state": database.snapshot()}


@router.get("/control/events")
def control_events(request: Request, limit: int = 100) -> dict:
    database: ControlDB = request.app.state.db
    return {"events": database.events(limit=max(1, min(limit, 500)))}
