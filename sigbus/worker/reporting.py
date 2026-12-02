"""Lifecycle state and runtime statistics."""
from dataclasses import dataclass, field
from enum import Enum


class State(Enum):
    NEW = "new"
    STARTING = "starting"
    READY = "ready"
    RUNNING = "running"
    STOPPING = "stopping"
    STOPPED = "stopped"
    FAILED = "failed"


@dataclass
class Stats:
    executions: int = 0
    completed: int = 0
    not_processed: int = 0
    interrupted: int = 0
    processing_seconds: float = 0.0
    max_processing_seconds: float = 0.0


@dataclass(frozen=True)
class StepFailure:
    target_time: object
    exception: Exception


@dataclass
class Report:
    state: State = State.NEW
    stats: Stats = field(default_factory=Stats)
    failures: list[StepFailure] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


@dataclass
class StageReport(Report):
    modules: dict[str, Report] = field(default_factory=dict)


