import threading

from sigbus.worker import Event, Periodic, SimulationWorker, Stage, ModuleSpec


class Receiver:
    def __init__(self):
        self.started = threading.Event()
        self.release = threading.Event()
        self.calls = 0
    def initialize(self):
        pass
    def run_once(self):
        self.calls += 1
        if self.calls == 1:
            self.started.set()
            assert self.release.wait(2)
            return
        return
    def finalize(self):
        pass


def test_notification_before_start_and_during_execution():
    receiver = Receiver()
    worker = SimulationWorker([Stage('receive', [ModuleSpec('receive', receiver)], Periodic(1), Event())], stop=2)
    worker.wake('receive')  # retained before bind/initialize
    errors = []
    def run():
        try:
            worker.run()
        except BaseException as exc:
            errors.append(exc)
    thread = threading.Thread(target=run)
    thread.start()
    try:
        assert receiver.started.wait(2)
        worker.wake('receive')
        worker.wake('receive')  # coalesced while processing
        receiver.release.set()
        thread.join(2)
        assert not thread.is_alive()
        assert receiver.calls == 2
        assert not errors
    finally:
        receiver.release.set()
        worker.stop()
        thread.join(2)


def test_stop_interrupts_unnotified_event():
    receiver = Receiver()
    worker = SimulationWorker([Stage('receive', [ModuleSpec('receive', receiver)], Periodic(1), Event())], stop=2)
    thread = threading.Thread(target=worker.run)
    thread.start()
    worker.stop()
    thread.join(2)
    assert not thread.is_alive()
    assert receiver.calls == 0
