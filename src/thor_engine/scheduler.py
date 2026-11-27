"""Applies Kafka input records to domain documents and emits what follows.

Each record is one read-modify-write of its domain document: facts,
settlements, gate decisions and the terminal state land atomically, together
with the record's offset. Kafka redelivers a record whenever the engine dies
between that write and the offset commit; the stored offset recognises the
replay, and the outputs the record produced the first time are sent again
instead of being lost.
"""

from __future__ import annotations

import json
import logging
from collections import deque
from collections.abc import Callable, Iterable, Mapping
from contextlib import suppress
from datetime import datetime, timedelta
from functools import cached_property
from typing import Any, Protocol

from thor_engine.conditions import MISSING, evaluate, has_fact, lookup
from thor_engine.flow import Flow, FlowRegistry, Node
from thor_engine.kafka_transport import Envelope, KafkaRecord, PoisonRecordError, utc_timestamp
from thor_engine.store.exceptions import (
    DomainNotEnlistedError,
    FactOverwriteError,
    InvalidPathError,
    ReenlistError,
)
from thor_engine.store.path_helper import set_by_path

log = logging.getLogger(__name__)

MESSAGE_SCHEMA_VERSION = 1
RUNNING = "running"
SETTLED = frozenset({"done", "failed", "skipped"})
TERMINAL = frozenset({"halted", "exhausted"})
_OUTCOME_STATUS = {"success": "done", "error": "failed", "skip": "skipped"}
# librdkafka refuses messages over message.max.bytes (1 MB by default); the
# rest of the envelope has to fit next to the facts and args.
DEFAULT_MAX_DISPATCH_BYTES = 900_000


class DomainStore(Protocol):
    def enlist_domain(self, dn: str, origin: str, args: dict, enlisted_at: str, flow_version: str) -> None: ...

    def apply_document_update(self, dn: str, update_fn: Callable[[dict], Any]) -> dict: ...

    def store_key(self, dn: str) -> str: ...


class Outputs(Protocol):
    def publish_dispatch(self, envelope: Envelope) -> None: ...

    def publish_finish(self, envelope: Envelope) -> None: ...

    def track_domain_flow(self, domain: str, flow_version: str) -> None: ...

    def record_late_result_drop(self, envelope: Envelope, *, flow_version: str | None = None) -> None: ...


class UnknownFlowVersion(LookupError):
    """A domain is pinned to a flow version the engine cannot find.

    Raised rather than dropping the record: the offset stays uncommitted and
    processing resumes once the artifact is back in the flow directory.
    """


class Scheduler:
    """Handles one input record; plug :meth:`handle` into the Kafka transport."""

    def __init__(
        self,
        flows: FlowRegistry,
        store: DomainStore,
        outputs: Outputs,
        clock: Callable[[], str] = utc_timestamp,
        max_dispatch_bytes: int = DEFAULT_MAX_DISPATCH_BYTES,
    ) -> None:
        self._flows = flows
        self._store = store
        self._outputs = outputs
        self._clock = clock
        self._max_dispatch_bytes = max_dispatch_bytes

    def handle(self, record: KafkaRecord) -> None:
        envelope = record.envelope
        if envelope.type == "domain.enlist":
            self._enlist(envelope)
        elif envelope.type != "service.result":
            raise ValueError(f"engine does not consume {envelope.type!r}")

        steps: list[_Step] = []
        now = self._clock()

        def apply(doc: dict) -> bool:
            try:
                step = _Step(self._flows, doc, record, now, self._max_dispatch_bytes)
                steps[:] = [step]
                return step.run()
            except UnknownFlowVersion:
                raise
            except Exception as exc:
                # The step does no I/O, so it would fail the same way every time. Nothing is
                # written yet, which makes the record safe to park; a failure after the write
                # is left to stop the engine, so a fixed one re-sends the outputs on replay.
                raise PoisonRecordError(f"{type(exc).__name__}: {exc}") from exc

        try:
            doc = self._store.apply_document_update(envelope.domain, apply)
        except DomainNotEnlistedError:
            log.warning("dropping %s for %s: domain is not enlisted", _describe(envelope), envelope.domain)
            return
        self._emit(steps[0], doc)

    def _enlist(self, envelope: Envelope) -> None:
        # A replay, an interrupted enlist or a real re-enlist; the step tells them apart.
        with suppress(ReenlistError):
            self._store.enlist_domain(
                envelope.domain,
                envelope.data["origin"],
                dict(envelope.data["args"]),
                envelope.occurred_at,
                self._flows.current.version,
            )

    def _emit(self, step: _Step, doc: dict) -> None:
        envelope = step.record.envelope
        if step.late:
            self._outputs.record_late_result_drop(envelope, flow_version=doc["flow_version"])
            return
        for node_id in step.dispatches:
            node = step.flow.nodes[node_id]
            self._outputs.publish_dispatch(self._dispatch(step, doc, node))
        if step.finished:
            self._outputs.publish_finish(self._finish(step, doc))
        elif step.enlisted:
            self._outputs.track_domain_flow(envelope.domain, step.flow.version)

    def _dispatch(self, step: _Step, doc: dict, node: Node) -> Envelope:
        return Envelope(
            type="service.dispatch",
            schema_version=MESSAGE_SCHEMA_VERSION,
            correlation_id=doc["engine"]["correlation_id"],
            domain=step.record.envelope.domain,
            occurred_at=step.now,
            data={
                "node_id": node.id,
                "index_path": [],  # scatter is not supported yet, so every instance is a root one
                "service": node.service,
                "flow_version": step.flow.version,
                **_payload(doc, node),
            },
        )

    def _finish(self, step: _Step, doc: dict) -> Envelope:
        return Envelope(
            type="domain.finish",
            schema_version=MESSAGE_SCHEMA_VERSION,
            correlation_id=doc["engine"]["correlation_id"],
            domain=step.record.envelope.domain,
            occurred_at=doc["verdict_at"],
            data={
                "state": doc["state"],
                "verdict": doc["verdict"],
                "verdict_threat": doc["verdict_threat"],
                "verdict_gate": doc["verdict_gate"],
                "flow_version": doc["verdict_flow_version"],
                "finished_at": doc["verdict_at"],
                "store_key": self._store.store_key(step.record.envelope.domain),
            },
        )


class _Step:
    """One record applied to one domain document.

    The store re-runs it from scratch when its transaction is retried, so it
    touches nothing but ``doc`` and its own fields.
    """

    def __init__(self, flows: FlowRegistry, doc: dict, record: KafkaRecord, now: str, max_dispatch_bytes: int) -> None:
        self._flows = flows
        self.doc = doc
        self.record = record
        self.now = now
        self._max_dispatch_bytes = max_dispatch_bytes
        self.dispatches: list[str] = []
        self.finished = False
        self.enlisted = False
        self.late = False
        self._settled: dict[str, dict[str, Any]] = doc.setdefault("settled", {})
        self._engine: dict[str, Any] = doc.setdefault("engine", {"consumed": {}})
        self._partition = f"{record.topic}:{record.partition}"

    @cached_property
    def flow(self) -> Flow:
        """The flow the domain is pinned to, looked up only when needed.

        A finished domain never needs it, so late results, replays and repeated
        enlists keep working after its artifact has been retired.
        """
        flow = self._flows.get(self.doc["flow_version"])
        if flow is None:
            raise UnknownFlowVersion(
                f"{self.doc['dn']} is pinned to flow {self.doc['flow_version']}, which is not in the "
                "flow directory; restore the artifact to let the engine continue"
            )
        return flow

    def run(self) -> bool:
        """Apply the record; False means the document is left unchanged."""
        if self._engine["consumed"].get(self._partition, -1) >= self.record.offset:
            return self._replay()
        if self.record.envelope.type == "domain.enlist":
            if not self._start():
                return False
        elif not self._apply_result():
            return False
        if self.doc["state"] == "running" and not any(entry["status"] == RUNNING for entry in self._settled.values()):
            self._terminate("exhausted", gate=None)
        self._engine["consumed"][self._partition] = self.record.offset
        return True

    def _replay(self) -> bool:
        """Re-send the record's outputs; True if that moved a deadline."""
        key = self.record.idempotency_key
        log.info("replayed %s for %s, re-sending its outputs", key, self.doc["dn"])
        if self.doc["state"] == "running":
            self.dispatches = [
                node_id
                for node_id, entry in self._settled.items()
                if entry["status"] == RUNNING and entry.get("by") == key
            ]
        self.finished = self._engine.get("finished_by") == key
        # The first send may never have left, so the timeout counts from this one. A timeout
        # already sent for the old deadline no longer matches and is ignored.
        rearmed = [node_id for node_id in self.dispatches if self.flow.nodes[node_id].timeout_ms is not None]
        for node_id in rearmed:
            self._arm(self._settled[node_id], self.flow.nodes[node_id])
        return bool(rearmed)

    def _start(self) -> bool:
        envelope = self.record.envelope
        if "enlisted_by" in self._engine:
            log.warning("ignoring repeated enlist of %s from %s", envelope.domain, self.record.idempotency_key)
            return False
        self._engine.update(
            enlisted_by=self.record.idempotency_key,
            correlation_id=envelope.correlation_id,
        )
        self.enlisted = True
        self._advance(self.flow.nodes.values())
        return True

    def _apply_result(self) -> bool:
        envelope = self.record.envelope
        data = envelope.data
        if self.doc["state"] in TERMINAL:
            self.late = True
            return False
        if envelope.correlation_id != self._engine.get("correlation_id"):
            log.warning("dropping %s for %s: it belongs to another run", _describe(envelope), envelope.domain)
            return False
        # Services written before results echoed their dispatch may leave these out.
        pinned = self.doc["flow_version"]
        if data.get("flow_version", pinned) != pinned or data.get("index_path", []) != []:
            log.warning(
                "contract violation: %s for %s does not match its dispatch (flow_version %r, index_path %r), dropped",
                _describe(envelope),
                envelope.domain,
                data.get("flow_version"),
                data.get("index_path"),
            )
            return False
        node = self.flow.nodes.get(data["node_id"])
        entry = self._settled.get(data["node_id"], {})
        if node is None or node.service != data["service"] or entry.get("status") != RUNNING:
            log.warning(
                "contract violation: unexpected %s for %s (node is %s), dropped",
                _describe(envelope),
                envelope.domain,
                entry.get("status", "not dispatched"),
            )
            return False

        if "deadline" in data and data["deadline"] != entry.get("deadline"):
            log.info("dropping the timeout of %s for %s: its dispatch was re-sent since", node.id, envelope.domain)
            return False

        written = self._write_facts(node, data["facts"])
        settlement = {"attempts": data["attempts"]}
        if "retry_log" in data:
            settlement["retry_log"] = data["retry_log"]
        if data["error"] is not None:
            settlement["reason"] = data["error"]["code"]
        self._settle(node, _OUTCOME_STATUS[data["outcome"]], **settlement)
        self._advance(self._after_settlement(node, written))
        return True

    def _write_facts(self, node: Node, facts: Mapping[str, Any]) -> list[str]:
        written = []
        for name, value in facts.items():
            # Only declared facts are written, otherwise a service could forge
            # engine-owned keys such as gate-pass markers.
            if name not in node.produces:
                log.warning("contract violation: %s does not declare fact %r, dropped", node.id, name)
                continue
            path = node.fact_path(name)
            try:
                set_by_path(self.doc, path, value)
            except (FactOverwriteError, InvalidPathError) as exc:
                log.warning("contract violation: %s cannot write %s: %s", node.id, path, exc)
                continue
            written.append(path)
        return written

    def _advance(self, candidates: Iterable[Node]) -> None:
        queue = deque(candidates)
        while queue and self.doc["state"] == "running":
            node = queue.popleft()
            if node.id in self._settled:
                continue
            if node.kind == "gate":
                if self._ready(node):
                    queue.extend(self._decide(node))
            elif self._unreachable(node):
                self._settle(node, "skipped", reason="required fact can no longer arrive")
                queue.extend(self._after_settlement(node, ()))
            elif self._ready(node):
                queue.extend(self._start_task(node))

    def _start_task(self, node: Node) -> list[Node]:
        if mistyped := node.mistyped_args(self.doc["args"]):
            log.warning(
                "contract violation: domain args of the wrong type for %s ignored: %s", node.id, ", ".join(mistyped)
            )
        size = len(json.dumps(_payload(self.doc, node), separators=(",", ":"), ensure_ascii=False).encode())
        if size > self._max_dispatch_bytes:
            # Spec: an oversized dispatch is dropped with a warning instead of
            # trimming its facts. Failing the node lets dependents skip.
            log.warning(
                "%s for %s needs a %d byte dispatch, limit is %d; failing the node",
                node.id,
                self.doc["dn"],
                size,
                self._max_dispatch_bytes,
            )
            self._settle(node, "failed", reason=f"dispatch of {size} bytes exceeds the limit")
            return self._after_settlement(node, ())
        entry = {"status": RUNNING, "at": self.now, "by": self.record.idempotency_key}
        self._arm(entry, node)
        self._settled[node.id] = entry
        self.dispatches.append(node.id)
        return []

    def _arm(self, entry: dict[str, Any], node: Node) -> None:
        """Give a running entry the deadline of its service's timeout, counted from now."""
        if node.timeout_ms is not None:
            deadline = _deadline(self.now, node.timeout_ms)
            entry["deadline"] = deadline.isoformat(timespec="milliseconds").replace("+00:00", "Z")

    def _decide(self, gate: Node) -> list[Node]:
        assert gate.condition is not None and gate.on_pass is not None, "validated when the flow was loaded"
        if evaluate(gate.condition, self.doc):
            self._settle(gate, "done")
            self._terminate("halted", gate=gate)
            return []
        self.doc[gate.on_pass] = True
        self._settle(gate, "done")
        return self._after_settlement(gate, (gate.on_pass,))

    def _terminate(self, state: str, gate: Node | None) -> None:
        # A halt stops new dispatches, including the ones queued by this record.
        for node_id in self.dispatches:
            del self._settled[node_id]
        self.dispatches = []
        self.doc.update(
            state=state,
            verdict=gate.on_halt if gate else None,
            verdict_threat=None,
            verdict_at=self.now,
            verdict_gate=gate.id if gate else None,
            verdict_case=gate.case if gate else None,
            verdict_flow_version=self.flow.version,
        )
        self._engine["finished_by"] = self.record.idempotency_key
        self.finished = True

    def _after_settlement(self, node: Node, written: Iterable[str]) -> list[Node]:
        return self.flow.awakened_by(paths=written, settled=[node.id]) + self.flow.consumers_of(node.id)

    def _settle(self, node: Node, status: str, **details: Any) -> None:
        self._settled[node.id] = {"status": status, "at": self.now, **details}

    def _is_settled(self, node_id: str) -> bool:
        return self._settled.get(node_id, {}).get("status") in SETTLED

    def _ready(self, node: Node) -> bool:
        return all(has_fact(self.doc, key) for key in node.wait_for_facts) and all(
            self._is_settled(dependency) for dependency in node.wait_for_settled
        )

    def _unreachable(self, node: Node) -> bool:
        """A required fact is absent and everything that could still write it has settled."""
        return any(
            lookup(self.doc, key) is MISSING
            and all(self._is_settled(producer) for producer in self.flow.producers_of(key))
            for key in node.wait_for_facts
        )


def _deadline(now: str, timeout_ms: float) -> datetime:
    return datetime.fromisoformat(now) + timedelta(milliseconds=timeout_ms)


def _payload(doc: dict, node: Node) -> dict[str, Any]:
    return {
        "args": {**node.args, **node.overrides(doc["args"])},
        "facts": {key: lookup(doc, key) for key in node.wait_for_facts},
    }


def _describe(envelope: Envelope) -> str:
    if envelope.type == "service.result":
        return f"result of {envelope.data['node_id']}"
    return envelope.type
