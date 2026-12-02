from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest
from sigbus import Bus, InProcessTransport, StateSpec
from sigbus.worker import ModuleSpec, Periodic, Stage, SimulationWorker, State
from sigbus.module import Module


def test_manual_work_spans_worker_passes():
    transport = InProcessTransport()
    bus = Bus(transport)
    specs = {'source': StateSpec('source', (2,), 'i8'),
             'result': StateSpec('result', (2,), 'i8')}
    bus = Bus(transport, specs=specs)
    source = bus.publisher(specs['source'])
    result = bus.subscriber(specs['result'])
    with source.acquire(7) as frame:
        frame.payload[...] = 4

    class Calculate(Module):
        def on_initialize(self):
            self.input = self.subscriber('source')
            self.output = self.publisher('result')
            self.node = self.make_node(subscribers=(self.input,), publishers=(self.output,))
            self.position = 0

        def on_run_once(self):
            if self.position == 0:
                self.node.reserve()
                self.frames = self.node.checkout()
            self.frames[self.output].payload[self.position] = self.frames[self.input].payload[self.position] * 2
            self.position += 1
            if self.position < 2:
                assert not result.has_frame()
                return
            self.node.commit()
            self.node.complete()
            assert self.drain()
            return

    module = Calculate(bus, inputs={'source': 'source'}, outputs={'result': 'result'})
    worker = SimulationWorker([Stage('calculate', [ModuleSpec('calculate', module)], Periodic(1000))], stop=.002)
    try:
        worker.run()
        assert module.position == 2
        assert module.input.closed and module.output.closed
        with result.acquire() as frame:
            assert frame.timestamp == 7
            assert (frame.payload == 8).all()
    finally:
        source.close()
        result.close()
        transport.close()


@pytest.mark.parametrize('use_node', [False, True])
def test_worker_stop_interrupts_checkout_without_ap_stop_wrapper(use_node):
    transport = InProcessTransport()
    bus = Bus(transport)
    specs = {'source': StateSpec('source', (2,), 'i8')}
    bus = Bus(transport, specs=specs)
    waiting = Event()

    class Waiting(Module):
        def on_initialize(self):
            self.input = self.subscriber('source')
            self.target = self.make_node(subscribers=(self.input,)) if use_node else self.input

        def on_run_once(self):
            self.target.reserve()
            waiting.set()
            self.target.checkout()  # No timeout or custom AP cancellation wiring.
            raise AssertionError('nothing was published')

    module = Waiting(bus, inputs={'source': 'source'})
    worker = SimulationWorker([Stage('waiting', [ModuleSpec('waiting', module)], Periodic(1000))], stop=.001)
    with ThreadPoolExecutor() as pool:
        future = pool.submit(worker.run)
        try:
            assert waiting.wait(2)
        finally:
            worker.stop()
        future.result(timeout=3)
    assert worker.state is State.STOPPED
    assert module.input.closed
    transport.close()


def test_module_drain_includes_standalone_partial_batch():
    from sigbus import StreamSpec
    transport = InProcessTransport()
    bus = Bus(transport)
    specs = {'out': StreamSpec('out', (1,), 'i8', batch_size=4, rate_hz=100)}
    bus = Bus(transport, specs=specs)
    class Noop(Module):
        def on_run_once(self):
            pass
    module = Noop(bus, outputs={'out': 'out'})
    module.initialize()
    output = module.publisher('out')
    subscriber = bus.subscriber(specs['out'])
    try:
        output.reserve(timestamp=1)
        frame = output.checkout()
        frame.payload[...] = 7
        output.commit()
        assert not subscriber.has_frame()
        assert module.drain()
        with subscriber.acquire() as frame:
            assert frame.payload[0] == 7
    finally:
        module.finalize()
        subscriber.close()
        transport.close()


class Noop(Module):
    def on_run_once(self):
        pass


def test_abstract_required_hook_and_bus_optional():
    with pytest.raises(TypeError):
        Module()
    for connections in ({'inputs': {'x': 'data'}}, {'outputs': {'x': 'data'}}):
        with pytest.raises(ValueError, match='Bus'):
            Noop(**connections)
    module = Noop()
    with pytest.raises(RuntimeError):
        module.run_once()
    with pytest.raises(RuntimeError):
        _ = module.inputs
    module.initialize()
    assert dict(module.inputs) == dict(module.outputs) == {}
    assert module.run_once() is None
    assert module.drain()
    with pytest.raises(RuntimeError):
        module.initialize()
    module.finalize()
    module.finalize()
    with pytest.raises(RuntimeError):
        module.run_once()
    with pytest.raises(RuntimeError):
        module.initialize()


def test_catalog_resolution_is_copied_readonly_and_local():
    spec = StateSpec('actual', (2,), 'i8')
    catalog = {'actual': spec}
    transport = InProcessTransport()
    bus = Bus(transport, specs=catalog)
    catalog.clear()
    connections = {'out': 'actual'}
    calls = []

    class Producer(Module):
        def on_validate(self):
            calls.append('validate')
            assert self.outputs['out'] is spec
            with pytest.raises(RuntimeError):
                self.publisher('out')

        def on_initialize(self):
            calls.append('initialize')
            self.out = self.publisher('out')
            self.node = self.make_node(publishers=(self.out,))

        def on_run_once(self):
            with self.node.acquire(timestamp=1) as frames:
                frames[self.out].payload[...] = 9

        def on_finalize(self):
            calls.append('finalize')
            assert not self.out.closed

    module = Producer(bus, outputs=connections)
    connections.clear()
    reader = bus.subscriber(spec)
    try:
        module.initialize()
        for mapping in (bus.specs, module.inputs, module.outputs):
            with pytest.raises(TypeError):
                mapping['new'] = spec
        with pytest.raises(AttributeError):
            module.outputs = {}
        with pytest.raises(KeyError):
            module.subscriber('out')
        module.run_once()
        assert module.drain()
        with reader.acquire() as frame:
            assert (frame.payload == 9).all()
        module.finalize()
        module.finalize()
        assert module.out.closed
        assert calls == ['validate', 'initialize', 'finalize']
    finally:
        module.finalize()
        reader.close()
        transport.close()


@pytest.mark.parametrize('phase', ['resolve', 'validate', 'initialize'])
def test_initialization_failure_cleanup_and_hook_order(phase):
    transport = InProcessTransport()
    spec = StateSpec('data', (), 'f8')
    bus = Bus(transport, specs={'data': spec})
    calls = []

    class Failing(Noop):
        def on_validate(self):
            calls.append('validate')
            if phase == 'validate':
                raise ValueError('validation')

        def on_initialize(self):
            calls.append('initialize')
            self.out = self.publisher('out')
            raise ValueError('initialization')

        def on_finalize(self):
            calls.append('finalize')
            raise ValueError('cleanup hook')

    module = Failing(bus, outputs={'out': 'missing' if phase == 'resolve' else 'data'})
    with pytest.raises((KeyError, ValueError)):
        module.initialize()
    with pytest.raises(RuntimeError):
        module.run_once()
    if phase == 'initialize':
        with pytest.raises(ValueError, match='cleanup hook'):
            module.finalize()
        assert module.out.closed
        assert calls == ['validate', 'initialize', 'finalize']
    else:
        module.finalize()
        assert calls == ([] if phase == 'resolve' else ['validate'])
    module.finalize()
    transport.close()


def test_bus_catalog_rejects_invalid_entries():
    transport = InProcessTransport()
    with pytest.raises(TypeError):
        Bus(transport, specs={'x': object()})
    with pytest.raises(ValueError):
        Bus(transport, specs={'x': StateSpec('y', (), 'f8')})
    transport.close()
