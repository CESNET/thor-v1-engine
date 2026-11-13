"""Compiled flow artifacts (flow.json) and the registry of deployed versions."""

from __future__ import annotations

import json
import threading
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from itertools import chain
from pathlib import Path
from typing import Any

from thor_engine.conditions import ConditionError, validate


ARTIFACT_SCHEMA_VERSION = 1
BASE_FACTS = frozenset({"dn", "origin", "args", "enlisted_at", "flow_version"})


class FlowError(ValueError):
    """A flow artifact is malformed or cannot be deployed."""


def related(key: str, path: str) -> bool:
    """True when writing ``path`` can make ``key`` present: same path, a parent or a child."""
    return key == path or key.startswith(f"{path}.") or path.startswith(f"{key}.")


@dataclass(frozen=True, slots=True)
class Node:
    id: str
    kind: str
    wait_for_facts: tuple[str, ...]
    wait_for_settled: tuple[str, ...]
    produces: tuple[str, ...]
    scope: str | None
    service: str | None = None
    args: Mapping[str, Any] = field(default_factory=dict)
    condition: Mapping[str, Any] | None = None
    case: str | None = None
    on_pass: str | None = None
    on_halt: str | None = None

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> Node:
        node = cls(
            id=raw["id"],
            kind=raw["kind"],
            wait_for_facts=tuple(raw["wait_for_facts"]),
            wait_for_settled=tuple(raw["wait_for_settled"]),
            produces=tuple(raw["produces"]),
            scope=raw["scope"],
            service=raw.get("service"),
            args=dict(raw.get("args") or {}),
            condition=raw.get("condition"),
            case=raw.get("case"),
            on_pass=raw.get("on_pass"),
            on_halt=raw.get("on_halt"),
        )
        node._validate(raw)
        return node

    def _validate(self, raw: Mapping[str, Any]) -> None:
        if self.kind == "scatter" or raw.get("scatter_context") is not None:
            # A dispatch carries no element index, so a result cannot be
            # attributed to its element. Needs a contract change first.
            raise FlowError(f"{self.id}: scatter is not supported by this engine yet")
        if self.kind == "task":
            if not self.service:
                raise FlowError(f"{self.id}: task has no service")
        elif self.kind == "gate":
            if not self.on_pass or not self.on_halt:
                raise FlowError(f"{self.id}: gate needs on_pass and on_halt")
            try:
                validate(self.condition)
            except ConditionError as exc:
                raise FlowError(f"{self.id}: {exc}") from exc
        else:
            raise FlowError(f"{self.id}: unknown node kind {self.kind!r}")
        relative = [key for key in self.wait_for_facts if key.startswith(".")]
        if relative:
            raise FlowError(f"{self.id}: relative keys outside a scatter: {relative}")

    @property
    def outputs(self) -> tuple[str, ...]:
        """Store paths this node may write."""
        if self.kind == "gate":
            return (self.on_pass,) if self.on_pass else ()
        return tuple(self.fact_path(name) for name in self.produces)

    def fact_path(self, name: str) -> str:
        return f"{self.scope}.{name}" if self.scope else name


@dataclass(frozen=True, slots=True)
class Flow:
    """One compiled flow version with the indexes the scheduler needs.

    The compiled ``triggers`` map is not read: the same index is derived from
    ``wait_for_facts`` at load, so the two can never disagree.
    """

    version: str
    nodes: Mapping[str, Node]
    _fact_waiters: Mapping[str, tuple[str, ...]]
    _settle_waiters: Mapping[str, tuple[str, ...]]
    _producers: Mapping[str, frozenset[str]]
    _consumers: Mapping[str, tuple[str, ...]]

    @classmethod
    def load(cls, path: Path) -> Flow:
        try:
            artifact = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise FlowError(f"cannot read flow artifact {path}: {exc}") from exc
        return cls.from_artifact(artifact)

    @classmethod
    def from_artifact(cls, artifact: Any) -> Flow:
        try:
            return cls._parse(artifact)
        except (KeyError, TypeError, AttributeError) as exc:
            raise FlowError(f"malformed flow artifact: {exc!r}") from exc

    @classmethod
    def _parse(cls, artifact: Mapping[str, Any]) -> Flow:
        if artifact["schema_version"] != ARTIFACT_SCHEMA_VERSION:
            raise FlowError(f"unsupported artifact schema_version {artifact['schema_version']!r}")
        version = artifact["version"]
        if not isinstance(version, str) or not version:
            raise FlowError("flow version must be a non-empty string")

        nodes: dict[str, Node] = {}
        for raw in artifact["nodes"]:
            node = Node.from_dict(raw)
            if node.id in nodes:
                raise FlowError(f"duplicate node id {node.id!r}")
            nodes[node.id] = node

        unknown = {dep for node in nodes.values() for dep in node.wait_for_settled} - nodes.keys()
        if unknown:
            raise FlowError("wait_for_settled names unknown nodes: " + ", ".join(sorted(unknown)))

        fact_waiters = _group((key, node.id) for node in nodes.values() for key in node.wait_for_facts)
        producers = {
            key: frozenset(
                node.id
                for node in nodes.values()
                if any(related(key, output) for output in node.outputs)
            )
            for key in fact_waiters
        }
        return cls(
            version=version,
            nodes=nodes,
            _fact_waiters=fact_waiters,
            _settle_waiters=_group(
                (dep, node.id) for node in nodes.values() for dep in node.wait_for_settled
            ),
            _producers=producers,
            _consumers=_group(
                (producer, waiter)
                for key, ids in producers.items()
                for producer in ids
                for waiter in fact_waiters[key]
            ),
        )

    @property
    def services(self) -> frozenset[str]:
        return frozenset(node.service for node in self.nodes.values() if node.service)

    def awakened_by(self, *, paths: Iterable[str] = (), settled: Iterable[str] = ()) -> list[Node]:
        """Nodes whose preconditions may have changed after these writes and settlements."""
        paths = tuple(paths)
        ids = chain(
            chain.from_iterable(
                waiters
                for key, waiters in self._fact_waiters.items()
                if any(related(key, path) for path in paths)
            ),
            chain.from_iterable(self._settle_waiters.get(node_id, ()) for node_id in settled),
        )
        return [self.nodes[node_id] for node_id in dict.fromkeys(ids)]

    def producers_of(self, key: str) -> frozenset[str]:
        return self._producers.get(key, frozenset())

    def consumers_of(self, node_id: str) -> list[Node]:
        """Nodes waiting on a fact that ``node_id`` may produce."""
        return [self.nodes[waiter] for waiter in self._consumers.get(node_id, ())]


def _group(pairs: Iterable[tuple[str, str]]) -> dict[str, tuple[str, ...]]:
    grouped: dict[str, dict[str, None]] = {}
    for key, value in pairs:
        grouped.setdefault(key, {})[value] = None
    return {key: tuple(values) for key, values in grouped.items()}


class FlowRegistry:
    """Deployed flow versions.

    Newly enlisted domains pin to the current version. Older versions stay
    loaded so in-flight domains finish on the version they started with. The
    service set is fixed for the engine's lifetime because it decides which
    Kafka topics the engine consumes.
    """

    def __init__(self, services: Iterable[str]) -> None:
        self.services = frozenset(services)
        self._flows: dict[str, Flow] = {}
        self._current: Flow | None = None
        self._lock = threading.Lock()

    @classmethod
    def of(cls, flows: Iterable[Flow]) -> FlowRegistry:
        """Registry subscribed to every service of ``flows``; the last one is current."""
        flows = tuple(flows)
        if not flows:
            raise FlowError("at least one flow artifact is required")
        registry = cls(chain.from_iterable(flow.services for flow in flows))
        for flow in flows:
            registry.deploy(flow)
        return registry

    def deploy(self, flow: Flow) -> None:
        unknown = flow.services - self.services
        if unknown:
            raise FlowError(
                "flow uses services the engine is not subscribed to (restart the engine with it): "
                + ", ".join(sorted(unknown))
            )
        with self._lock:
            self._current = self._flows.setdefault(flow.version, flow)

    @property
    def current(self) -> Flow:
        with self._lock:
            if self._current is None:
                raise LookupError("no flow is deployed")
            return self._current

    def get(self, version: str) -> Flow | None:
        with self._lock:
            return self._flows.get(version)

    def versions(self) -> list[str]:
        with self._lock:
            return list(self._flows)
