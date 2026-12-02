"""Execution contracts shared by Module and Worker, independent of either."""
from dataclasses import dataclass, field
from fractions import Fraction
from threading import Event
from time import monotonic


class StepNotProcessed(Exception):
    """The current planned step could not be processed; later steps may run."""


class ActivationDeadlineExceeded(StepNotProcessed, TimeoutError):
    """The real-time activation/acquisition window expired."""


class ExecutionStopped(InterruptedError):
    """Cooperative cancellation, distinct from an arbitrary InterruptedError."""


@dataclass(frozen=True)
class ExecutionContext:
    """Data time is in seconds; deadline is an absolute monotonic-clock time."""
    target_time: Fraction
    deadline: float | None = None
    _stop_event: Event = field(default_factory=Event, repr=False, compare=False)

    @property
    def stop_requested(self):
        return self._stop_event.is_set()

    def check(self):
        if self.stop_requested:
            raise ExecutionStopped("execution stopped")
        if self.deadline is not None and monotonic() >= self.deadline:
            raise ActivationDeadlineExceeded("activation window expired")
