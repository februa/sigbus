"""Stage threads in one process; modules within each stage run sequentially."""
from abc import ABC, abstractmethod
import inspect
import threading
import time
import traceback

from .reporting import Report, StepFailure, StageReport, State
from .scheduling import Event, ExecutionStep, data_time
from ..execution import ExecutionContext, StepNotProcessed, ExecutionStopped


class WorkerError(RuntimeError):
    pass


class Worker(ABC):
    """Single-use coordinator. Each Stage owns one non-daemon thread.

    All lifecycle methods of a module run on its stage thread. Stop is
    cooperative; all hooks must return in finite time. No process is created.
    """
    def __init__(self, stages, *, start=0, stop):
        self.stages = tuple(stages)
        self.start, self.stop_time = data_time(start), data_time(stop)
        if self.stop_time < self.start:
            raise ValueError("stop must be at or after start")
        # Snapshot custom plans now: changes after construction cannot alter a run.
        self._plans = {}
        for stage in self.stages:
            steps = tuple(stage.plan.steps(start=self.start, stop=self.stop_time))
            previous = None
            for step in steps:
                if not isinstance(step, ExecutionStep):
                    raise TypeError("plans must yield ExecutionStep")
                if not self.start <= step.target_time < self.stop_time:
                    raise ValueError("planned time is outside the execution range")
                if previous is not None and (step.target_time <= previous.target_time or step.index <= previous.index):
                    raise ValueError("planned times and indices must increase")
                previous = step
            self._plans[stage.name] = steps
        self._context_calls = {}
        names = [stage.name for stage in self.stages]
        if not names or len(names) != len(set(names)):
            raise ValueError("provide stages with unique names")
        modules = [spec.module for stage in self.stages for spec in stage.modules]
        if len({id(module) for module in modules}) != len(modules):
            raise ValueError("each registration must own a distinct module instance")
        self.reports = {stage.name: StageReport(modules={spec.name: Report() for spec in stage.modules})
                        for stage in self.stages}
        self.state = State.NEW
        self._stop = threading.Event()
        self._wakes = {stage.name: threading.Event() for stage in self.stages}
        self._notifications = {stage.name: threading.Event() for stage in self.stages}
        self._notification_lock = threading.Lock()
        self._run_lock = threading.Lock()
        self._error_lock = threading.Lock()
        self._failures = []
        for module in modules:
            parameters = inspect.signature(module.run_once).parameters
            self._context_calls[id(module)] = "context" in parameters or any(
                p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters.values())
            bind_stop = getattr(module, "bind_stop_event", None)
            if callable(bind_stop):
                bind_stop(self._stop)

    def stop(self):
        """Stop future module calls and interrupt schedule waits, not active code."""
        self._stop.set()
        self.wake()

    def wake(self, stage=None):
        """Notify one stage, or all stages; condition state must already be updated."""
        with self._notification_lock:
            names = self._wakes if stage is None else (stage,)
            for name in names:
                self._notifications[name].set()
                self._wakes[name].set()

    def _error(self, stage, module, exc):
        report = self.reports[stage.name]
        detail = traceback.format_exc()
        report.errors.append(detail)
        if module is not None:
            report.modules[module.name].errors.append(detail)
        with self._error_lock:
            self._failures.append(exc)
        self.stop()

    @staticmethod
    def _timed_call(callback, stats):
        stats.executions += 1
        began = time.monotonic()
        try:
            return callback()
        finally:
            elapsed = time.monotonic() - began
            stats.processing_seconds += elapsed
            stats.max_processing_seconds = max(stats.max_processing_seconds, elapsed)

    def _stage_thread(self, stage, ready, done, gate, cleanup, epoch):
        report = self.reports[stage.name]
        initialized = []
        current = None
        try:
            report.state = State.STARTING
            for spec in stage.modules:
                if self._stop.is_set():
                    break
                current = spec
                initialized.append(spec)
                report.modules[spec.name].state = State.STARTING
                spec.module.initialize()
                report.modules[spec.name].state = State.READY
            current = None
            report.state = State.READY
            ready.set()
            gate.wait()
            if self._stop.is_set():
                return
            report.state = State.RUNNING
            for step in self._plans[stage.name]:
                if self._stop.is_set():
                    break
                context = self._context(step, epoch[0])
                try:
                    self._wait_activation(stage, context, epoch[0])
                except StepNotProcessed as exc:
                    self._record_failure(report, context, exc)
                    for spec in stage.modules:
                        self._record_failure(report.modules[spec.name], context, exc)
                    continue
                failed = False
                def run_pass():
                    nonlocal current, failed
                    for spec in stage.modules:
                        if self._stop.is_set():
                            break
                        current = spec
                        module_report = report.modules[spec.name]
                        module_report.state = State.RUNNING
                        try:
                            context.check()
                            callback = spec.module.run_once
                            if self._context_calls[id(spec.module)]:
                                callback = lambda: spec.module.run_once(context=context)
                            self._timed_call(callback, module_report.stats)
                        except StepNotProcessed as exc:
                            failed = True
                            self._record_failure(module_report, context, exc)
                            report.failures.append(StepFailure(context.target_time, exc))
                        except ExecutionStopped:
                            module_report.stats.interrupted += 1
                            raise
                        else:
                            module_report.stats.completed += 1
                    current = None
                self._timed_call(run_pass, report.stats)
                if self._stop.is_set():
                    report.stats.interrupted += 1
                elif failed:
                    report.stats.not_processed += 1
                else:
                    report.stats.completed += 1
        except BaseException as exc:
            if isinstance(exc, ExecutionStopped) and self._stop.is_set():
                report.stats.interrupted += 1
            else:
                self._error(stage, current, exc)
        finally:
            report.state = State.STOPPING
            ready.set()  # release startup coordinator even when initialize failed
            done.set()
            # Keep endpoints alive until every stage has left its execution loop.
            cleanup.wait()
            for spec in reversed(initialized):
                module_report = report.modules[spec.name]
                module_report.state = State.STOPPING
                try:
                    spec.module.finalize()
                except BaseException as exc:
                    self._error(stage, spec, exc)
                module_report.state = State.FAILED if module_report.errors else State.STOPPED
            for module_report in report.modules.values():
                if module_report.state is State.NEW:
                    module_report.state = State.STOPPED
            report.state = State.FAILED if report.errors else State.STOPPED

    def run(self):
        if not self._run_lock.acquire(blocking=False):
            raise RuntimeError("Worker is already running")
        try:
            if self.state is not State.NEW:
                raise RuntimeError("Worker instances are single-use")
            return self._run()
        finally:
            self._run_lock.release()

    def _run(self):
        self.state = State.STARTING
        gate, cleanup = threading.Event(), threading.Event()
        epoch = [0.0]
        started = []
        coordinator_error = None
        try:
            for stage in self.stages:
                ready, done = threading.Event(), threading.Event()
                thread = threading.Thread(target=self._stage_thread,
                    args=(stage, ready, done, gate, cleanup, epoch),
                    name=f"worker:{stage.name}", daemon=False)
                thread.start()
                started.append((thread, ready, done))
            while not all(ready.is_set() for _, ready, _ in started):
                if self._stop.wait(0.01):
                    break
            epoch[0] = time.monotonic()
            self.state = State.RUNNING
            gate.set()
            for _, _, done in started:
                while not done.wait(0.05):
                    pass
        except BaseException as exc:
            coordinator_error = exc
            self.stop()
        finally:
            self.state = State.STOPPING
            gate.set()
            # Cooperatively wait before releasing resources used by other stages.
            for _, _, done in started:
                done.wait()
            cleanup.set()
            for thread, _, _ in started:
                thread.join()
            for report in self.reports.values():
                if report.state is State.NEW:
                    report.state = State.STOPPED
                    for module_report in report.modules.values():
                        module_report.state = State.STOPPED
            self.state = State.FAILED if coordinator_error or self._failures else State.STOPPED
        if coordinator_error is not None:
            raise coordinator_error
        if self._failures:
            # Preserve interrupt/system-exit semantics across the thread boundary.
            interrupt = next((exc for exc in self._failures if not isinstance(exc, Exception)), None)
            if interrupt is not None:
                raise interrupt
            failed = ", ".join(name for name, report in self.reports.items() if report.errors)
            raise WorkerError(f"Stage failure: {failed}; see reports for tracebacks") from self._failures[0]
        return self.reports


    @staticmethod
    def _record_failure(report, context, exc):
        report.stats.not_processed += 1
        report.failures.append(StepFailure(context.target_time, exc))

    @abstractmethod
    def _context(self, step, epoch):
        """Attach the execution mode's wait budget to a data-time step."""

    @abstractmethod
    def _wait_activation(self, stage, context, epoch):
        """Wait for this data-time step without consuming input."""

    def _wait_condition(self, stage, context):
        condition = stage.condition
        wake = self._wakes[stage.name]
        while True:
            wake.clear()
            context.check()
            if condition is None:
                return
            if isinstance(condition, Event):
                with self._notification_lock:
                    notification = self._notifications[stage.name]
                    if notification.is_set():
                        notification.clear()
                        return
                delay = None
            else:
                if condition.condition():
                    return
                delay = condition.interval
            if context.deadline is not None:
                remaining = max(0, context.deadline - time.monotonic())
                delay = remaining if delay is None else min(delay, remaining)
            wake.wait(delay)


class RealtimeWorker(Worker):
    """Run against a monotonic epoch; allow one planned period for acquisition."""
    def _context(self, step, epoch):
        deadline = epoch + float(step.target_time - self.start + step.activation_window)
        return ExecutionContext(step.target_time, deadline, self._stop)

    def _wait_activation(self, stage, context, epoch):
        delay = epoch + float(context.target_time - self.start) - time.monotonic()
        if delay > 0:
            self._stop.wait(delay)
        self._wait_condition(stage, context)


class SimulationWorker(Worker):
    """Consume the same plan without wall-clock pacing or acquisition deadlines."""
    def _context(self, step, epoch):
        return ExecutionContext(step.target_time, None, self._stop)

    def _wait_activation(self, stage, context, epoch):
        self._wait_condition(stage, context)
