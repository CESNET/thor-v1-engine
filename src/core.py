"""The decision core of the THOR V1 engine."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable

MESSAGE_SCHEMA_VERSION = 1
BASE_FACT_NAMES = frozenset({"dn", "origin", "args", "enlisted_at", "flow_version"})
BOOKKEEPING = frozenset(
    {
        "settled",
        "dispatched",
        "state",
        "verdict",
        "verdict_threat",
        "verdict_at",
        "verdict_gate",
        "verdict_case",
        "verdict_flow_version",
    }
)

GateEvaluator = Callable[[dict[str, Any], "DomainDoc"], bool]

Reporter = Callable[[str], None]


def silent(reason: str) -> None:
    """The default :data:`Reporter`, for callers that do not want the reports."""


def store_key(domain: str) -> str:
    """The key one domain's document lives under."""
    return f"thor:domain:{domain}"


def path_parts(key: str) -> list[str]:
    return [part for part in key.split(".") if part]


def read_path(document: dict[str, Any], key: str) -> tuple[bool, Any]:
    """Follow a dot path into ``document``. Returns ``(found, value)``."""
    node: Any = document
    for part in path_parts(key):
        if not isinstance(node, dict) or part not in node:
            return False, None
        node = node[part]
    return True, node


def write_path(document: dict[str, Any], key: str, value: Any) -> None:
    """Write ``value`` at a dot path, creating intermediate objects as needed."""
    parts = path_parts(key)
    node = document
    for part in parts[:-1]:
        child = node.get(part)
        if not isinstance(child, dict):
            child = {}
            node[part] = child
        node = child
    node[parts[-1]] = value


def ancestor_prefixes(key: str) -> list[str]:
    """Every prefix of ``key`` that names a position in the document, shortest first."""
    parts = path_parts(key)
    return [".".join(parts[: count + 1]) for count in range(len(parts))]


# ---------------------------------------------------------------------------------------
# The compiled flow, indexed
# ---------------------------------------------------------------------------------------


class UnsupportedFlow(Exception):
    """The artifact uses a construct this engine build does not implement."""


@dataclass(frozen=True)
class FlowPlan:
    """A compiled ``flow.json`` plus the indexes the event loop needs."""

    version: str
    artifact: dict[str, Any]
    nodes_by_id: dict[str, dict[str, Any]]
    waiters_by_fact: dict[str, frozenset[str]]
    wake_by_settled: dict[str, frozenset[str]]
    entry_nodes: tuple[str, ...]
    service_names: tuple[str, ...]

    @classmethod
    def build(cls, artifact: dict[str, Any]) -> FlowPlan:
        if not isinstance(artifact, dict):
            raise UnsupportedFlow("flow artifact must be a JSON object")

        schema_version = artifact.get("schema_version")
        if schema_version != 1:
            raise UnsupportedFlow(
                f"flow artifact schema_version {schema_version!r}; this engine reads version 1"
            )

        version = artifact.get("version")
        nodes = artifact.get("nodes")
        if not isinstance(version, str) or not isinstance(nodes, list) or not nodes:
            raise UnsupportedFlow("not a flow artifact: it needs a version and a node list")

        nodes_by_id: dict[str, dict[str, Any]] = {}
        waiters: dict[str, set[str]] = {}
        wake_by_settled: dict[str, set[str]] = {}
        entry: list[str] = []
        services: set[str] = set()

        for node in nodes:
            node_id = node["id"]
            kind = node["kind"]
            if kind not in ("task", "gate"):
                raise UnsupportedFlow(
                    f"node {node_id!r} is kind {kind!r}: this build dispatches task nodes "
                    "and evaluates gate nodes, so a flow with scatters cannot run yet"
                )

            nodes_by_id[node_id] = node
            for fact in node.get("wait_for_facts") or ():
                waiters.setdefault(fact, set()).add(node_id)
            for waited in node.get("wait_for_settled") or ():
                wake_by_settled.setdefault(waited, set()).add(node_id)

            if kind == "task":
                services.add(node["service"])
                if not node.get("wait_for_facts") and not node.get("wait_for_settled"):
                    entry.append(node_id)

        return cls(
            version=version,
            artifact=artifact,
            nodes_by_id=nodes_by_id,
            waiters_by_fact={fact: frozenset(ids) for fact, ids in waiters.items()},
            wake_by_settled={node: frozenset(ids) for node, ids in wake_by_settled.items()},
            entry_nodes=tuple(entry),
            service_names=tuple(sorted(services)),
        )


# ---------------------------------------------------------------------------------------
# The domain document
# ---------------------------------------------------------------------------------------


class DomainDoc:
    """One domain's document: facts, engine bookkeeping, terminal record."""

    def __init__(self, domain: str, document: dict[str, Any] | None = None) -> None:
        self._domain = domain
        self.raw = document if document is not None else {}
        self.raw.setdefault("settled", {})
        self.raw.setdefault("dispatched", {})
        self.raw.setdefault("state", "running")
        self.dirty = False

    @property
    def domain(self) -> str:
        """The domain name."""
        return self.raw.get("dn", self._domain)

    @property
    def flow_version(self) -> str | None:
        return self.raw.get("flow_version")

    @property
    def state(self) -> str:
        return self.raw["state"]

    @property
    def terminal(self) -> bool:
        """True once the domain halted or exhausted; nothing may change after that."""
        return self.state != "running"

    # -- facts --------------------------------------------------------------------------

    def has_fact(self, key: str) -> bool:
        parts = path_parts(key)
        if not parts or parts[0] in BOOKKEEPING:
            return False
        found, _ = read_path(self.raw, key)
        return found

    def fact(self, key: str, default: Any = None) -> Any:
        found, value = read_path(self.raw, key)
        return value if found else default

    def write_fact(self, key: str, value: Any, node: dict[str, Any] | None = None) -> bool:
        """Write one fact, returning False when it was rejected."""
        target = self.scoped_key(node, key)
        parts = path_parts(target)
        if not parts:
            raise ValueError(f"node wrote an unusable fact key {key!r}")
        if parts[0] in BOOKKEEPING or parts[0] in BASE_FACT_NAMES:
            raise ValueError(f"node {key!r} resolves to engine-reserved key {target!r}")
        if self.has_fact(target):
            return False
        write_path(self.raw, target, value)
        self.dirty = True
        return True

    def write_base_fact(self, key: str, value: Any) -> bool:
        """Write one of the engine's own base facts, bypassing the reserved-name check."""
        if self.has_fact(key):
            return False
        write_path(self.raw, key, value)
        self.dirty = True
        return True

    @staticmethod
    def scoped_key(node: dict[str, Any] | None, key: str) -> str:
        if node is None:
            return key
        scope = node.get("scope")
        if not scope or scope == ".":
            return key
        if key == scope or key.startswith(f"{scope}."):
            return key
        return f"{scope}.{key}"

    def snapshot(self, node: dict[str, Any]) -> dict[str, Any]:
        """The dispatch input snapshot: every key the node waits on, as one object."""
        return {key: self.fact(key) for key in node.get("wait_for_facts") or []}

    # -- bookkeeping --------------------------------------------------------------------

    def is_settled(self, node_id: str) -> bool:
        return node_id in self.raw["settled"]

    def settle(self, node_id: str, status: str, at: str, result: dict[str, Any]) -> None:
        """Record a terminal node state: done, failed or skipped."""
        record = {"status": status, "at": at, "attempts": result.get("attempts")}
        if "retry_log" in result:
            record["retry_log"] = result["retry_log"]
        self.raw["settled"][node_id] = record
        self.raw["dispatched"].pop(node_id, None)
        self.dirty = True

    def is_dispatched(self, node_id: str) -> bool:
        return node_id in self.raw["dispatched"]

    def mark_dispatched(self, node_id: str, service: str, at: str) -> None:
        """Record work in flight."""
        self.raw["dispatched"][node_id] = {"service": service, "at": at}
        self.dirty = True

    # -- terminal state -----------------------------------------------------------------

    def write_terminal(
        self,
        state: str,
        at: str,
        flow_version: str,
        verdict: str | None = None,
        gate_id: str | None = None,
        gate_case: str | None = None,
        threat: str | None = None,
    ) -> None:
        """Write the terminal record, once."""
        self.raw["state"] = state
        self.raw["verdict"] = verdict
        self.raw["verdict_threat"] = threat
        self.raw["verdict_at"] = at
        self.raw["verdict_gate"] = gate_id
        self.raw["verdict_case"] = gate_case
        self.raw["verdict_flow_version"] = flow_version
        self.dirty = True

    def to_json(self) -> dict[str, Any]:
        """The document as it is stored. ``json.dumps``-able as it stands."""
        return self.raw

    @classmethod
    def from_json(cls, document: dict[str, Any]) -> DomainDoc:
        return cls(document["dn"], document)


# ---------------------------------------------------------------------------------------
# Actions: what the runtime hands the core
# ---------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Enlisted:
    """A ``domain.enlist`` message. ``message`` is the decoded envelope."""

    message: dict[str, Any]


@dataclass(frozen=True)
class ResultArrived:
    """A ``service.result`` message. ``message`` is the decoded envelope."""

    message: dict[str, Any]


Action = Enlisted | ResultArrived


# ---------------------------------------------------------------------------------------
# The cycle
# ---------------------------------------------------------------------------------------


def apply_action(
    doc: DomainDoc,
    plan: FlowPlan,
    action: Action,
    evaluate_gate: GateEvaluator,
    now: str,
    report: Reporter = silent,
) -> list[dict[str, Any]]:
    """Handle one message for one domain and return what to publish."""
    if doc.terminal:
        report(f"{doc.domain}: already {doc.state}, message dropped")
        return []

    trail = action.message["correlation_id"]

    if isinstance(action, Enlisted):
        new_facts = _write_base_facts(doc, plan, action.message)
        new_settlements: list[str] = []
    else:
        new_facts, new_settlements = _apply_result(doc, plan, action.message, now, report)

    halted, gate_facts, gate_settlements = _evaluate_gates(doc, plan, evaluate_gate, now)
    new_facts += gate_facts
    new_settlements += gate_settlements

    if halted is not None:
        return [_finish_message(doc, plan.version, trail)]

    # A task waiting on nothing appears in no trigger list at all, so enlist has to seed it
    # explicitly or it would never run.
    seed = plan.entry_nodes if isinstance(action, Enlisted) else ()
    dispatches = _dispatch_eligible(doc, plan, new_facts, new_settlements, seed, trail, now)
    finish = _finish_if_exhausted(doc, plan, now, trail)
    return dispatches + ([finish] if finish else [])


BASE_FACTS = (
    ("dn", lambda message, plan: message["domain"]),
    ("origin", lambda message, plan: message["data"]["origin"]),
    ("args", lambda message, plan: message["data"]["args"]),
    ("enlisted_at", lambda message, plan: message["occurred_at"]),
    ("flow_version", lambda message, plan: plan.version),
)


def _write_base_facts(
    doc: DomainDoc, plan: FlowPlan, message: dict[str, Any]
) -> list[str]:
    """Write the base facts every flow may rely on without declaring a producer."""
    return [
        key
        for key, value_of in BASE_FACTS
        if doc.write_base_fact(key, value_of(message, plan))
    ]


OUTCOME_STATUS = {"success": "done", "error": "failed", "skip": "skipped"}


def _apply_result(
    doc: DomainDoc,
    plan: FlowPlan,
    message: dict[str, Any],
    now: str,
    report: Reporter,
) -> tuple[list[str], list[str]]:
    """Write a result's facts under its node's scope and settle that node."""
    node_id = message["data"]["node_id"]
    node = plan.nodes_by_id.get(node_id)
    if node is None:
        raise ValueError(
            f"result for node {node_id!r}, which flow {plan.version} does not define"
        )
    if doc.is_settled(node_id):
        report(f"{node_id}: duplicate result for an already settled node, dropped")
        return [], []

    written: list[str] = []
    outcome = message["data"]["outcome"]
    if outcome == "success":
        for key, value in message["data"]["facts"].items():
            if doc.write_fact(key, value, node):
                written.append(key)
            else:
                # Facts are immutable: the duplicate is dropped and reported, never
                # written over (SPEC.md, "Duplicate-result rule").
                report(f"{node_id}: re-supplied fact {key!r} already in store, dropped")

    doc.settle(node_id, OUTCOME_STATUS[outcome], now, message["data"])
    return written, [node_id]


def _runnable(doc: DomainDoc, plan: FlowPlan, node: dict[str, Any]) -> bool:
    """True when ``node`` could be dispatched right now."""
    node_id = node["id"]
    if doc.is_settled(node_id) or doc.is_dispatched(node_id):
        return False
    if not all(doc.has_fact(key) for key in node.get("wait_for_facts") or []):
        return False
    return all(doc.is_settled(waited) for waited in node.get("wait_for_settled") or [])


def _evaluable_gates(doc: DomainDoc, plan: FlowPlan) -> list[dict[str, Any]]:
    """Gates whose preceding work has settled, in authoring order."""
    return [
        node
        for node in plan.artifact["nodes"]
        if node["kind"] == "gate"
        and not doc.is_settled(node["id"])
        and all(doc.is_settled(waited) for waited in node.get("wait_for_settled") or [])
    ]


def _evaluate_gates(
    doc: DomainDoc,
    plan: FlowPlan,
    evaluate_gate: GateEvaluator,
    now: str,
) -> tuple[dict[str, Any] | None, list[str], list[str]]:
    """Evaluate gates until none is left to evaluate."""
    written: list[str] = []
    settled: list[str] = []

    while True:
        evaluable = _evaluable_gates(doc, plan)
        if not evaluable:
            return None, written, settled

        gate = evaluable[0]
        if evaluate_gate(gate, doc):
            doc.settle(gate["id"], "done", now, {})
            doc.write_terminal(
                "halted",
                now,
                plan.version,
                verdict=gate.get("on_halt") or "halted",
                gate_id=gate["id"],
                gate_case=gate.get("case"),
            )
            return gate, written, settled

        doc.settle(gate["id"], "done", now, {})
        settled.append(gate["id"])
        on_pass = gate.get("on_pass")
        if on_pass and doc.write_fact(on_pass, True):
            written.append(on_pass)


def _dispatch_eligible(
    doc: DomainDoc,
    plan: FlowPlan,
    new_facts: list[str],
    new_settlements: list[str],
    seed: tuple[str, ...],
    trail: str,
    now: str,
) -> list[dict[str, Any]]:
    """Dispatch every node the writes and settlements above may have unblocked."""
    candidates: set[str] = set(seed)
    for fact in new_facts:
        for prefix in ancestor_prefixes(fact):
            candidates.update(plan.waiters_by_fact.get(prefix, ()))
    for settled in new_settlements:
        candidates.update(plan.wake_by_settled.get(settled, ()))

    outbox: list[dict[str, Any]] = []
    for node_id in sorted(candidates):
        node = plan.nodes_by_id[node_id]
        if node["kind"] != "task" or not _runnable(doc, plan, node):
            continue
        doc.mark_dispatched(node_id, node["service"], now)
        outbox.append(_dispatch_message(node, doc, plan.version, trail, now))
    return outbox


def _dispatch_message(
    node: dict[str, Any], doc: DomainDoc, flow_version: str, trail: str, now: str
) -> dict[str, Any]:
    """A ``service.dispatch`` envelope body. The snapshot is the service's only input."""
    return _envelope(
        "service.dispatch",
        trail,
        doc.domain,
        now,
        {
            "node_id": node["id"],
            "service": node["service"],
            "flow_version": flow_version,
            "args": dict(node.get("args") or {}),
            "facts": doc.snapshot(node),
        },
    )


def _finish_if_exhausted(
    doc: DomainDoc, plan: FlowPlan, now: str, trail: str
) -> dict[str, Any] | None:
    """Finish the domain when no node can run again and no gate halted it."""
    for node in plan.artifact["nodes"]:
        if doc.is_settled(node["id"]):
            continue
        if doc.is_dispatched(node["id"]):
            return None
        if _runnable(doc, plan, node):
            return None

    doc.write_terminal("exhausted", now, plan.version)
    return _finish_message(doc, plan.version, trail)


def _finish_message(doc: DomainDoc, flow_version: str, trail: str) -> dict[str, Any]:
    """A ``domain.finish`` envelope body, read back out of the terminal record."""
    return _envelope(
        "domain.finish",
        trail,
        doc.domain,
        doc.raw["verdict_at"],
        {
            "state": doc.state,
            "verdict": doc.raw["verdict"],
            "verdict_threat": doc.raw["verdict_threat"],
            "verdict_gate": doc.raw["verdict_gate"],
            "flow_version": flow_version,
            "finished_at": doc.raw["verdict_at"],
            "store_key": store_key(doc.domain),
        },
    )


def _envelope(
    message_type: str, trail: str, domain: str, occurred_at: str, data: dict[str, Any]
) -> dict[str, Any]:
    """An envelope body without ``id``: the runtime stamps its own identity on each one."""
    return {
        "type": message_type,
        "schema_version": MESSAGE_SCHEMA_VERSION,
        "correlation_id": trail,
        "domain": domain,
        "occurred_at": occurred_at,
        "data": data,
    }
