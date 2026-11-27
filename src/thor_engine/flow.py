"""Compiled flow artifacts (flow.json) and the registry of deployed versions."""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from itertools import chain
from pathlib import Path
from typing import Any

from thor_engine.conditions import ConditionError, validate

log = logging.getLogger(__name__)

ARTIFACT_SCHEMA_VERSION = 1
CURRENT_FILE = "current.json"
# A year. Anything longer is a typo, and Infinity or 1e300 would only fail on dispatch.
MAX_TIMEOUT_MS = 365 * 24 * 3600 * 1000

# Service argument types a compiled flow may declare in accepted_args.
ARG_TYPES: dict[str, Callable[[Any], bool]] = {
    "string": lambda value: isinstance(value, str),
    "number": lambda value: type(value) in (int, float),
    "boolean": lambda value: type(value) is bool,
    "null": lambda value: value is None,
    "collection": lambda value: isinstance(value, list),
}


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
    accepted_args: Mapping[str, str] | None = None
    timeout_ms: float | None = None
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
            accepted_args=raw.get("accepted_args"),
            timeout_ms=raw.get("timeout_ms"),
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
            if self.timeout_ms is not None and (
                type(self.timeout_ms) not in (int, float) or not 0 < self.timeout_ms <= MAX_TIMEOUT_MS
            ):
                raise FlowError(f"{self.id}: timeout_ms must be a positive number of at most a year")
            if self.accepted_args is not None:
                if unknown := set(self.accepted_args.values()) - ARG_TYPES.keys():
                    raise FlowError(f"{self.id}: unknown argument types {sorted(unknown)}")
                if undeclared := self.args.keys() - self.accepted_args.keys():
                    raise FlowError(f"{self.id}: args missing from accepted_args: {sorted(undeclared)}")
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

    def overrides(self, domain_args: Mapping[str, Any]) -> dict[str, Any]:
        """Domain args the service takes: declared names whose values have the declared type."""
        if self.accepted_args is None:
            # Compiled before accepted_args existed: no types, any value for an arg the flow sets.
            return {name: value for name, value in domain_args.items() if name in self.args}
        return {
            name: value
            for name, value in domain_args.items()
            if name in self.accepted_args and ARG_TYPES[self.accepted_args[name]](value)
        }

    def mistyped_args(self, domain_args: Mapping[str, Any]) -> list[str]:
        """Declared args whose domain value has the wrong type and is therefore ignored."""
        taken = self.overrides(domain_args)
        return [name for name in domain_args if name in (self.accepted_args or {}) and name not in taken]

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
    digest: str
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
            key: frozenset(node.id for node in nodes.values() if any(related(key, output) for output in node.outputs))
            for key in fact_waiters
        }
        return cls(
            version=version,
            digest=hashlib.sha256(json.dumps(artifact, sort_keys=True).encode()).hexdigest(),
            nodes=nodes,
            _fact_waiters=fact_waiters,
            _settle_waiters=_group((dep, node.id) for node in nodes.values() for dep in node.wait_for_settled),
            _producers=producers,
            _consumers=_group(
                (producer, waiter) for key, ids in producers.items() for producer in ids for waiter in fact_waiters[key]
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
                waiters for key, waiters in self._fact_waiters.items() if any(related(key, path) for path in paths)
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
    """Loaded flow versions.

    Newly enlisted domains pin to the current version. Older versions stay
    loaded so in-flight domains finish on the version they started with. The
    service set is fixed for the engine's lifetime because it decides which
    Kafka topics the engine consumes.
    """

    def __init__(self, services: Iterable[str]) -> None:
        self.services = frozenset(services)
        self._flows: dict[str, Flow] = {}
        self._current: Flow | None = None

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

    def add(self, flow: Flow) -> None:
        """Make a version available without making it current."""
        unknown = flow.services - self.services
        if unknown:
            raise FlowError(
                f"flow {flow.version} uses services the engine is not subscribed to "
                "(restart the engine to pick them up): " + ", ".join(sorted(unknown))
            )
        loaded = self._flows.setdefault(flow.version, flow)
        if loaded.digest != flow.digest:
            raise FlowError(f"flow version {flow.version} is already loaded with different content")

    def activate(self, version: str) -> None:
        if version not in self._flows:
            raise FlowError(f"flow version {version} is not loaded")
        self._current = self._flows[version]

    def deploy(self, flow: Flow) -> None:
        self.add(flow)
        self.activate(flow.version)

    @property
    def current(self) -> Flow:
        if self._current is None:
            raise LookupError("no flow is deployed")
        return self._current

    def get(self, version: str) -> Flow | None:
        return self._flows.get(version)

    def versions(self) -> list[str]:
        return list(self._flows)


class FlowDirectory(FlowRegistry):
    """Registry that follows a directory of compiled artifacts.

    All engine instances read the same directory, so deploying is a file
    change rather than a command sent to one process: add the new artifact and
    point ``current.json`` at it (symlink or copy). Keep the older artifacts
    while domains pinned to them are running; a restarted engine can only
    finish those domains if their artifact is still there. With a single
    artifact, ``current.json`` is optional.
    """

    def __init__(
        self,
        path: Path,
        *,
        refresh_seconds: float = 10.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.path = path
        self._refresh_seconds = refresh_seconds
        self._clock = clock
        self._files: dict[Path, tuple[tuple[int, int, int], str | None]] = {}
        flows = [flow for _path, flow in self._changed_files(strict=True)]
        if not flows:
            raise FlowError(f"no flow artifacts in {path}")
        super().__init__(chain.from_iterable(flow.services for flow in flows))
        for flow in flows:
            self.add(flow)
        self._follow_current(strict=True)
        self._refreshed_at = clock()

    @property
    def current(self) -> Flow:
        if self._clock() - self._refreshed_at >= self._refresh_seconds:
            self.refresh()
        return super().current

    def get(self, version: str) -> Flow | None:
        flow = super().get(version)
        if flow is None:
            self.refresh()
            flow = super().get(version)
        return flow

    def refresh(self) -> None:
        """Pick up new or changed artifacts and follow ``current.json``.

        A bad artifact is logged and skipped; the engine keeps running on
        what it already has.
        """
        for path, flow in self._changed_files(strict=False):
            try:
                self.add(flow)
            except FlowError as exc:
                log.error("ignoring %s: %s", path, exc)
                self._files[path] = (self._files[path][0], None)
        self._follow_current(strict=False)
        self._refreshed_at = self._clock()

    def _changed_files(self, strict: bool) -> list[tuple[Path, Flow]]:
        changed = []
        present = set()
        for path in sorted(self.path.glob("*.json")):
            present.add(path)
            try:
                stat = path.stat()
                signature = (stat.st_ino, stat.st_mtime_ns, stat.st_size)
                if path in self._files and self._files[path][0] == signature:
                    continue
                self._files[path] = (signature, None)
                flow = Flow.load(path)
            except (OSError, FlowError) as exc:
                if strict:
                    raise FlowError(f"{path}: {exc}") from exc
                log.error("ignoring %s: %s", path, exc)
                continue
            self._files[path] = (signature, flow.version)
            changed.append((path, flow))
        for gone in self._files.keys() - present:
            del self._files[gone]
        return changed

    def _follow_current(self, strict: bool) -> None:
        pointer = self._files.get(self.path / CURRENT_FILE)
        if pointer is not None:
            version = pointer[1]
        elif len(self._flows) == 1:
            version = next(iter(self._flows))
        else:
            version = None
        if version is None:
            if strict:
                raise FlowError(f"{self.path}: cannot tell which flow is current; point {CURRENT_FILE} at it")
            return
        if self._current is None or self._current.version != version:
            self.activate(version)
            log.info("flow %s is now current", version)
