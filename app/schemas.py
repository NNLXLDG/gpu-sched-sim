from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field, field_validator

from app.scheduler import Policy


class SimTaskIn(BaseModel):
    task_id: str | None = None
    arrival_time: float = Field(ge=0)
    gpu_count: int = Field(ge=1, le=32)
    duration: float = Field(gt=0)
    task_type: Literal["eval", "training", "other"] = "eval"


class SimulationRequest(BaseModel):
    nodes: int = Field(default=3, ge=1, le=32)
    gpus_per_node: int = Field(default=4, ge=1, le=16)
    tasks: list[SimTaskIn] = Field(min_length=1, max_length=500)
    policies: list[Policy] = Field(default_factory=lambda: list(Policy), min_length=1)

    @field_validator("policies")
    @classmethod
    def policies_unique(cls, value: list[Policy]) -> list[Policy]:
        return list(dict.fromkeys(value))


class BenchmarkRequest(BaseModel):
    n_tasks: int = Field(default=2000, ge=1, le=20000)
    seed: int = 2026
    nodes: int = Field(default=3, ge=1, le=32)
    gpus_per_node: int = Field(default=4, ge=1, le=16)
    training_fraction: float = Field(default=0.15, ge=0, le=1)
    mean_interarrival: float = Field(default=5.8, gt=0)
    training_min: int = Field(default=45, ge=1)
    training_max: int = Field(default=75, ge=1)
    eval_min: int = Field(default=5, ge=1)
    eval_max: int = Field(default=15, ge=1)
    policies: list[Policy] = Field(default_factory=lambda: list(Policy), min_length=1)

    @field_validator("policies")
    @classmethod
    def policies_unique(cls, value: list[Policy]) -> list[Policy]:
        return list(dict.fromkeys(value))

    @field_validator("training_max", "eval_max")
    @classmethod
    def ranges_valid(cls, value: int, info) -> int:
        minimum = info.data.get("training_min" if info.field_name == "training_max" else "eval_min")
        if minimum is not None and value < minimum:
            raise ValueError("maximum duration must be >= minimum duration")
        return value


class ControlResetRequest(BaseModel):
    node_count: int = Field(default=3, ge=1, le=32)
    gpus_per_node: int = Field(default=4, ge=1, le=16)


class HeartbeatRequest(BaseModel):
    instance_id: str
    generation: int = Field(ge=1)


class StopAckRequest(BaseModel):
    instance_id: str
    generation: int = Field(ge=1)


class RestartRequest(BaseModel):
    new_instance_id: str | None = None
    gpu_count: int | None = Field(default=None, ge=1, le=16)


class ControlTaskRequest(BaseModel):
    task_id: str | None = None
    task_type: Literal["eval", "training", "other"] = "eval"
    gpu_count: int = Field(ge=1, le=32)
    duration: float = Field(gt=0)
    arrival_time: float = Field(default=0, ge=0)
    allocate: bool = False


class CompleteRequest(BaseModel):
    instance_id: str
    execution_version: int = Field(ge=1)
    result: dict = Field(default_factory=dict)
