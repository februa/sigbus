"""SigBus module lifecycle and ownership of application endpoints and Nodes."""
from abc import ABC, abstractmethod
from threading import Event
from types import MappingProxyType
from typing import final

from .node import Node


class Module(ABC):
    """Reusable AP with public helpers and overridable ``on_*`` hooks.

    Lifecycle methods and helpers are final (checked by type checkers).
    Underscore-prefixed members are implementation details. Calls on one
    instance must be serialized; instances cannot be restarted.
    """
    def __init__(self, bus=None, *, inputs=None, outputs=None, interval=0.001):
        self._input_names = dict(inputs or {})
        self._output_names = dict(outputs or {})
        if bus is None and (self._input_names or self._output_names):
            raise ValueError("a Bus is required when inputs or outputs are specified")
        for mapping in (self._input_names, self._output_names):
            if any(not isinstance(k, str) or not k or
                   not isinstance(v, str) or not v for k, v in mapping.items()):
                raise ValueError("connections must map nonempty AP names to bus names")
        self.stop_event = Event()
        self.bus = bus
        self.interval = interval
        self.nodes = []
        self._endpoints = []
        self._inputs = self._outputs = None
        self._state = "new"
        self._hook_started = False
        self._context = None

    @property
    @final
    def inputs(self):
        """Read-only local input name -> Spec, available from on_validate."""
        if self._inputs is None:
            raise RuntimeError("connections have not been resolved")
        return self._inputs

    @property
    @final
    def outputs(self):
        """Read-only local output name -> Spec, available from on_validate."""
        if self._outputs is None:
            raise RuntimeError("connections have not been resolved")
        return self._outputs

    def _resolve_connections(self):
        specs = {} if self.bus is None else self.bus.specs
        inputs = {name: specs[target] for name, target in self._input_names.items()}
        outputs = {name: specs[target] for name, target in self._output_names.items()}
        self._inputs = MappingProxyType(inputs)
        self._outputs = MappingProxyType(outputs)

    @final
    def bind_stop_event(self, event):
        self.stop_event = event
        for node in self.nodes:
            node.stop_event = event
        for endpoint in self._endpoints:
            endpoint.stop_event = event

    @final
    def initialize(self):
        """Resolve and validate connections before invoking AP initialization."""
        if self._state != "new":
            raise RuntimeError("Module can only be initialized once")
        self._state = "validating"
        try:
            self._resolve_connections()
            self.on_validate()
            self._state = "initializing"
            self._hook_started = True
            self.on_initialize()
        except BaseException:
            self._state = "failed"
            raise
        self._state = "ready"

    @property
    @final
    def context(self):
        if self._context is None:
            raise RuntimeError("no execution context is active")
        return self._context

    @final
    def run_once(self, context=None):
        """Run one AP step with an optional, call-scoped execution context."""
        if self._state != "ready":
            raise RuntimeError("Module is not ready")
        self._context = context
        resources = [*self.nodes, *self._endpoints]
        previous = [resource.execution_context for resource in resources]
        try:
            for resource in resources:
                resource.execution_context = context
            return self.on_run_once()
        finally:
            for resource, old in zip(resources, previous):
                resource.execution_context = old
            # Resources created during the call also lose their call context.
            for resource in [*self.nodes, *self._endpoints]:
                if resource not in resources:
                    resource.execution_context = None
            self._context = None

    def on_validate(self):
        """Optional AP checks; do not allocate endpoints here."""

    def on_initialize(self):
        """Optional AP connection and state initialization."""

    @abstractmethod
    def on_run_once(self):
        """Required AP step; acquisition and commit remain explicit."""
        raise NotImplementedError

    def on_finalize(self):
        """Optional cleanup, including after partial on_initialize failure."""

    def _require_connections(self):
        if self._state not in ("initializing", "ready"):
            raise RuntimeError("endpoints and Nodes require initialization")

    @final
    def publisher(self, name, **kwargs):
        self._require_connections()
        spec = self.outputs[name]
        endpoint = self.bus.publisher(spec, **kwargs)
        endpoint.stop_event = self.stop_event
        endpoint.execution_context = self._context
        self._endpoints.append(endpoint)
        return endpoint

    @final
    def subscriber(self, name, **kwargs):
        self._require_connections()
        spec = self.inputs[name]
        endpoint = self.bus.subscriber(spec, **kwargs)
        endpoint.stop_event = self.stop_event
        endpoint.execution_context = self._context
        self._endpoints.append(endpoint)
        return endpoint

    @final
    def make_node(self, *, subscribers=(), publishers=()):
        self._require_connections()
        node = Node(interval=self.interval, stop_event=self.stop_event)
        node.execution_context = self._context
        self.nodes.append(node)
        for endpoint in subscribers:
            node.add_subscriber(endpoint)
            if endpoint in self._endpoints:
                self._endpoints.remove(endpoint)
        for endpoint in publishers:
            node.add_publisher(endpoint)
            if endpoint in self._endpoints:
                self._endpoints.remove(endpoint)
        return node

    @final
    def drain(self):
        """Drain owned Nodes and standalone endpoints; False means cancellation."""
        for node in self.nodes:
            if not node.drain():
                return False
        for endpoint in self._endpoints:
            if not endpoint.closed and not endpoint.drain():
                return False
        return True

    @final
    def finalize(self):
        """Finalize at most once and always attempt owned-resource cleanup."""
        if self._state == "closed":
            return
        self._state = "closed"
        errors = []
        if self._hook_started:
            try:
                self.on_finalize()
            except BaseException as exc:
                errors.append(exc)
        self._cleanup_resources(errors)

    def _cleanup_resources(self, errors):
        for node in reversed(self.nodes):
            try:
                node.abort()
                if self.stop_event.is_set():
                    node.discard()
                elif not node.close(flush_partial=False):
                    node.discard()
            except BaseException as exc:
                errors.append(exc)
                try:
                    node.discard()
                except BaseException as cleanup:
                    exc.add_note(f"Node discard failed: {cleanup!r}")
        # Unregistered endpoints still own their automatically created resources.
        for endpoint in reversed(self._endpoints):
            if not endpoint.closed:
                try:
                    endpoint.abort()
                    if self.stop_event.is_set():
                        endpoint.discard()
                    elif not endpoint.close(flush_partial=False):
                        endpoint.discard()
                except BaseException as exc:
                    errors.append(exc)
        if errors:
            for exc in errors[1:]:
                errors[0].add_note(f"Additional cleanup failure: {exc!r}")
            raise errors[0]
