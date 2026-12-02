"""Immutable data-time plans and independent activation conditions."""
from dataclasses import dataclass
from fractions import Fraction
import math
from typing import Protocol, Iterator, Callable


def data_time(value):
    if not math.isfinite(value):
        raise ValueError("data time must be finite")
    return Fraction(str(value)) if isinstance(value, float) else Fraction(value)


@dataclass(frozen=True)
class ExecutionStep:
    index: int
    target_time: Fraction
    activation_window: Fraction

    def __post_init__(self):
        object.__setattr__(self, "target_time", data_time(self.target_time))
        object.__setattr__(self, "activation_window", data_time(self.activation_window))
        if self.index < 0 or self.activation_window <= 0:
            raise ValueError("step index must be nonnegative and window positive")


class ExecutionPlan(Protocol):
    def steps(self, *, start, stop) -> Iterator[ExecutionStep]: ...


@dataclass(frozen=True)
class Periodic:
    rate_hz: float
    phase: float = 0

    def __post_init__(self):
        if data_time(self.rate_hz) <= 0:
            raise ValueError("rate_hz must be positive")
        data_time(self.phase)

    def steps(self, *, start, stop):
        start, stop = data_time(start), data_time(stop)
        period = 1 / data_time(self.rate_hz)
        phase = data_time(self.phase)
        first = math.ceil((start - phase) / period)
        tick = first
        while (target := phase + tick * period) < stop:
            yield ExecutionStep(tick - first, target, period)
            tick += 1


@dataclass(frozen=True)
class Polling:
    """A no-argument, non-consuming predicate, called after initialization."""
    condition: Callable
    interval: float = 0.001

    def __post_init__(self):
        if not callable(self.condition):
            raise TypeError("condition must be a callable predicate")
        if not math.isfinite(self.interval) or self.interval <= 0:
            raise ValueError("interval must be finite and positive")


@dataclass(frozen=True)
class Event:
    """One coalesced notification permits one planned pass."""
