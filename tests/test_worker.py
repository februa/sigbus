import threading
import time
from fractions import Fraction
import pytest

from sigbus import Module as BaseModule, Bus, InProcessTransport, StateSpec
from sigbus.worker import (
    ModuleSpec, Stage, Periodic, Polling, Event, ExecutionStep,
    Worker, SimulationWorker, RealtimeWorker, WorkerError, State,
    StepNotProcessed, ActivationDeadlineExceeded, ExecutionStopped,
)


class Module:
    def __init__(self, name="module", log=None):
        self.name = name
        self.log = [] if log is None else log
        self.threads = []
        self.contexts = []

    def initialize(self):
        self.threads.append(threading.get_ident())
        self.log.append((self.name, "initialize"))

    def run_once(self, context=None):
        self.threads.append(threading.get_ident())
        self.contexts.append(context)
        self.log.append((self.name, "run"))

    def finalize(self):
        self.threads.append(threading.get_ident())
        self.log.append((self.name, "finalize"))


def stage(name, module, rate=1, condition=None):
    return Stage(name, [ModuleSpec("module", module)], Periodic(rate), condition)


def test_plan_exact_data_time_and_half_open_range():
    steps = tuple(Periodic(4).steps(start=0, stop=50))
    assert len(steps) == 200
    assert steps[-1].target_time == Fraction(199, 4)
    assert steps[0].activation_window == Fraction(1, 4)
    assert [s.target_time for s in Periodic(.2).steps(start=0, stop=11)] == [0, 5, 10]
    assert [s.target_time for s in Periodic(2, phase=.25).steps(start=.5, stop=1)] == [Fraction(3, 4)]


def test_stage_order_and_thread_affinity():
    log = []
    a, b = Module("a", log), Module("b", log)
    worker = SimulationWorker([Stage("ab", [ModuleSpec("a", a), ModuleSpec("b", b)], Periodic(1))], stop=3)
    reports = worker.run()
    assert log[:2] == [("a", "initialize"), ("b", "initialize")]
    assert [n for n, action in log if action == "run"] == ["a", "b"] * 3
    assert log[-2:] == [("b", "finalize"), ("a", "finalize")]
    assert len(set(a.threads + b.threads)) == 1
    assert a.threads[0] != threading.get_ident()
    assert reports["ab"].stats.completed == 3
    with pytest.raises(RuntimeError, match="single-use"):
        worker.run()


def test_stage_threads_overlap_and_distinct_rates():
    barrier = threading.Barrier(2, timeout=2)
    class Concurrent(Module):
        def run_once(self, context=None):
            if not self.contexts:
                barrier.wait()
            super().run_once(context)
    a, b = Concurrent(), Concurrent()
    SimulationWorker([stage("a", a), stage("b", b, .2)], stop=10).run()
    assert len(a.contexts) == 10 and len(b.contexts) == 2
    assert a.threads[0] != b.threads[0]


def test_return_values_are_ignored_and_context_is_optional():
    class Plain(Module):
        def run_once(self):
            self.log.append("run")
            return object()
    m = Plain()
    SimulationWorker([stage("plain", m)], stop=3).run()
    assert m.log.count("run") == 3


def test_step_failure_does_not_skip_downstream_or_end_plan():
    log = []
    class Missing(Module):
        def run_once(self):
            self.log.append((self.name, "run"))
            raise StepNotProcessed("missing")
    a, b = Missing("a", log), Module("b", log)
    report = SimulationWorker([Stage("ab", [ModuleSpec("a", a), ModuleSpec("b", b)], Periodic(1))], stop=2).run()["ab"]
    assert [n for n, action in log if action == "run"] == ["a", "b"] * 2
    assert report.modules["a"].stats.not_processed == 2
    assert report.modules["b"].stats.completed == 2
    assert [f.target_time for f in report.modules["a"].failures] == [0, 1]


def test_failure_cleanup_including_partial_initialize():
    log = []
    class Broken(Module):
        def initialize(self):
            super().initialize()
            raise ValueError("init failed")
        def finalize(self):
            super().finalize()
            raise ValueError("cleanup failed")
    worker = SimulationWorker([Stage("chain", [ModuleSpec("a", Module("a", log)),
        ModuleSpec("b", Broken("b", log)), ModuleSpec("c", Module("c", log))], Periodic(1))], stop=1)
    with pytest.raises(WorkerError) as error:
        worker.run()
    assert str(error.value.__cause__) == "init failed"
    assert log[-2:] == [("b", "finalize"), ("a", "finalize")]
    assert len(worker.reports["chain"].modules["b"].errors) == 2


def test_error_stops_other_waiting_stage():
    class Broken(Module):
        def run_once(self):
            raise ValueError("run failed")
    worker = SimulationWorker([stage("bad", Broken()),
        stage("peer", Module(), condition=Polling(lambda: False, interval=60))], stop=1)
    with pytest.raises(WorkerError):
        worker.run()
    assert worker.state is State.FAILED
    assert worker.reports["peer"].stats.executions == 0


def test_arbitrary_interrupted_error_is_not_swallowed():
    class Broken(Module):
        def run_once(self):
            raise InterruptedError("unrelated")
    worker = SimulationWorker([stage("bad", Broken())], stop=1)
    with pytest.raises(WorkerError):
        worker.run()


def test_all_initialized_before_run_and_cleanup_after_all_runs():
    initialized = [threading.Event(), threading.Event()]
    finished = threading.Event()
    class A(Module):
        def initialize(self):
            initialized[0].set()
        def run_once(self):
            assert initialized[1].is_set()
        def finalize(self):
            assert finished.is_set()
    class B(Module):
        def initialize(self):
            initialized[1].set()
        def run_once(self):
            assert initialized[0].is_set()
            finished.set()
    SimulationWorker([stage("a", A()), stage("b", B())], stop=1).run()


def test_stop_interrupts_long_polling_wait():
    checked = threading.Event()
    def predicate():
        checked.set()
        return False
    worker = SimulationWorker([stage("waiting", Module(), condition=Polling(predicate, interval=60))], stop=1)
    thread = threading.Thread(target=worker.run)
    thread.start()
    try:
        assert checked.wait(2)
    finally:
        worker.stop()
        thread.join(2)
    assert not thread.is_alive()
    assert worker.state is State.STOPPED


def test_plan_is_snapshotted_at_construction():
    class Plan:
        times = [0, 2]
        def steps(self, *, start, stop):
            for i, t in enumerate(self.times):
                yield ExecutionStep(i, t, 1)
    plan = Plan()
    m = Module()
    worker = SimulationWorker([Stage("custom", [ModuleSpec("m", m)], plan)], stop=3)
    plan.times.clear()
    worker.run()
    assert [c.target_time for c in m.contexts] == [0, 2]


def test_realtime_waits_until_period_and_records_missed_windows():
    times = []
    class Slow(Module):
        def run_once(self):
            times.append(time.monotonic())
            if len(times) == 1:
                time.sleep(.075)
    report = RealtimeWorker([stage("s", Slow(), 50)], stop=.1).run()["s"]
    assert len(times) >= 2
    assert report.modules["module"].stats.not_processed == report.stats.not_processed
    assert report.stats.not_processed >= 2
    assert all(isinstance(f.exception, ActivationDeadlineExceeded) for f in report.failures)


def test_polling_deadline_does_not_call_ap():
    m = Module()
    report = RealtimeWorker([stage("s", m, 100, Polling(lambda: False))], stop=.02).run()["s"]
    assert not m.contexts
    assert report.stats.not_processed == 2


def test_simulation_waits_past_period_without_skipping():
    ready = threading.Event()
    m = Module()
    worker = SimulationWorker([stage("s", m, 1000, Polling(ready.is_set))], stop=.001)
    thread = threading.Thread(target=worker.run)
    thread.start()
    try:
        time.sleep(.02)
        assert thread.is_alive() and not m.contexts
        ready.set()
        thread.join(2)
        assert len(m.contexts) == 1
        assert m.contexts[0].deadline is None
    finally:
        worker.stop()
        thread.join(2)


@pytest.mark.parametrize("use_node", [True, False])
def test_context_reaches_node_and_manual_endpoint_deadline(use_node):
    transport = InProcessTransport()
    bus = Bus(transport, specs={"s": StateSpec("s", (), "i8")})
    class Reader(BaseModule):
        def on_initialize(self):
            self.sub = self.subscriber("s")
            self.target = self.make_node(subscribers=(self.sub,)) if use_node else self.sub
        def on_run_once(self):
            self.target.reserve()
            try:
                self.target.checkout()
            finally:
                self.target.abort()
    m = Reader(bus, inputs={"s": "s"})
    try:
        report = RealtimeWorker([stage("s", m, 100)], stop=.01).run()["s"]
        assert report.modules["module"].stats.not_processed == 1
        assert isinstance(report.modules["module"].failures[0].exception, ActivationDeadlineExceeded)
        with pytest.raises(RuntimeError, match="no execution context"):
            _ = m.context
    finally:
        transport.close()


def test_context_removed_after_exception_and_standalone_call_works():
    class AP(BaseModule):
        def on_run_once(self):
            if self._test_context:
                assert self.context.target_time == 0
                raise StepNotProcessed()
    m = AP()
    m._test_context = True
    SimulationWorker([stage("s", m)], stop=1).run()
    with pytest.raises(RuntimeError, match="no execution context"):
        _ = m.context
    n = AP()
    n._test_context = False
    n.initialize()
    n.run_once()
    n.finalize()


@pytest.mark.parametrize("value", [0, -1, float("nan"), float("inf")])
def test_invalid_period(value):
    with pytest.raises(ValueError):
        Periodic(value)
    with pytest.raises(ValueError):
        Polling(lambda: True, interval=value)


def test_no_shared_module_registration():
    m = Module()
    with pytest.raises(ValueError, match="distinct"):
        SimulationWorker([stage("a", m), stage("b", m)], stop=1)


def test_base_worker_requires_execution_policy():
    with pytest.raises(TypeError):
        Worker([stage("a", Module())], stop=1)


def test_stage_base_exception_propagates_after_cleanup():
    class Interrupted(Module):
        def run_once(self):
            raise KeyboardInterrupt()
    m = Interrupted()
    with pytest.raises(KeyboardInterrupt):
        SimulationWorker([stage("interrupt", m)], stop=1).run()
    assert m.log[-1][1] == "finalize"


def test_stop_before_run_does_not_initialize():
    m = Module()
    worker = SimulationWorker([stage("s", m)], stop=1)
    worker.stop()
    worker.run()
    assert not m.log


def test_slow_fifo_pipeline_finishes_every_stage_plan():
    from sigbus import StreamSpec, FIFOPolicy
    transport = InProcessTransport()
    bus = Bus(transport, specs={name: StreamSpec(name, (), "i8", slots=2, rate_hz=1000)
                               for name in ("ab", "bc", "cd")})
    output = []
    class Source(BaseModule):
        def on_initialize(self):
            self.pub = self.publisher("out", policy=FIFOPolicy(overflow="block"))
            self.node = self.make_node(publishers=(self.pub,))
        def on_run_once(self):
            index = int(self.context.target_time * 1000)
            with self.node.acquire(timestamp=index) as frames:
                frames[self.pub].payload[...] = index
    class Transform(BaseModule):
        def on_initialize(self):
            self.sub = self.subscriber("in")
            self.pub = self.publisher("out", policy=FIFOPolicy(overflow="block"))
            self.node = self.make_node(subscribers=(self.sub,), publishers=(self.pub,))
        def on_run_once(self):
            with self.node.acquire() as frames:
                time.sleep(.003)  # Longer than the planned period.
                frames[self.pub].payload[...] = frames[self.sub].payload + 1
    class Sink(BaseModule):
        def on_initialize(self):
            self.sub = self.subscriber("in")
            self.node = self.make_node(subscribers=(self.sub,))
        def on_run_once(self):
            with self.node.acquire() as frames:
                output.append((self.context.target_time, frames[self.sub].payload.item()))
    apps = [
        Source(bus, outputs={"out": "ab"}),
        Transform(bus, inputs={"in": "ab"}, outputs={"out": "bc"}),
        Transform(bus, inputs={"in": "bc"}, outputs={"out": "cd"}),
        Sink(bus, inputs={"in": "cd"}),
    ]
    worker = SimulationWorker([stage(str(i), app, 1000) for i, app in enumerate(apps)], stop=.01)
    errors = []
    def run():
        try:
            worker.run()
        except BaseException as exc:
            errors.append(exc)
    thread = threading.Thread(target=run)
    thread.start()
    try:
        thread.join(3)
        assert not thread.is_alive()
        assert not errors
        assert output == [(Fraction(i, 1000), i + 2) for i in range(10)]
        assert all(r.stats.completed == 10 for r in worker.reports.values())
    finally:
        worker.stop()
        thread.join(3)
        transport.close()


def test_direct_endpoint_acquisition_inherits_worker_deadline():
    transport = InProcessTransport()
    bus = Bus(transport, specs={"s": StateSpec("s", (), "i8")})
    class Reader(BaseModule):
        def on_initialize(self):
            self.sub = self.subscriber("in")
        def on_run_once(self):
            with self.sub.acquire():
                raise AssertionError("no value exists")
    try:
        app = Reader(bus, inputs={"in": "s"})
        report = RealtimeWorker([stage("s", app, 100)], stop=.01).run()["s"]
        assert report.modules["module"].stats.not_processed == 1
        assert isinstance(report.modules["module"].failures[0].exception, ActivationDeadlineExceeded)
    finally:
        transport.close()


def test_module_finalize_does_not_publish_unplanned_partial_batch():
    from sigbus import StreamSpec
    transport = InProcessTransport()
    bus = Bus(transport, specs={"s": StreamSpec("s", (), "i8", rate_hz=1, batch_size=4)})
    subscriber = bus.subscriber(bus.specs["s"])
    class Source(BaseModule):
        def on_initialize(self):
            self.pub = self.publisher("out")
            self.node = self.make_node(publishers=(self.pub,))
        def on_run_once(self):
            with self.node.acquire(timestamp=0) as frames:
                frames[self.pub].payload[...] = 7
    try:
        app = Source(bus, outputs={"out": "s"})
        SimulationWorker([stage("s", app)], stop=1).run()
        assert not subscriber.has_frame()
    finally:
        subscriber.close()
        transport.close()
