"""In-memory doubles for the scheduler's store and Kafka outputs."""

from __future__ import annotations

import copy
from collections.abc import Callable
from pathlib import Path
from typing import Any

from thor_engine.kafka_transport import Envelope, KafkaRecord
from thor_engine.store.adapter import FactStoreAdapter, new_domain_document
from thor_engine.store.exceptions import DomainNotEnlistedError, ReenlistError
from thor_kfc.cli import main as kfc_main

LOCAL_DEMO = Path(__file__).resolve().parents[1] / "examples" / "local-dev"


def compile_local_demo(output_dir: Path) -> Path:
    output = output_dir / "flow.json"
    code = kfc_main(
        [
            "compile",
            str(LOCAL_DEMO / "catalog.kdl"),
            str(LOCAL_DEMO / "flow.kdl"),
            "-o",
            str(output),
        ]
    )
    if code != 0:
        raise AssertionError(f"Local demo compilation failed with exit code {code}")
    return output


class MemoryStore:
    """Same document semantics as the Dragonfly adapter, without the server."""

    store_key = staticmethod(FactStoreAdapter.store_key)

    def __init__(self) -> None:
        self.documents: dict[str, dict] = {}
        self.writes = 0

    def enlist_domain(self, dn: str, origin: str, args: dict, enlisted_at: str, flow_version: str) -> None:
        dn = FactStoreAdapter.normalize_dn(dn)
        if dn in self.documents:
            raise ReenlistError(dn)
        self.documents[dn] = new_domain_document(dn, origin, dict(args), enlisted_at, flow_version)

    def apply_document_update(self, dn: str, update_fn: Callable[[dict], Any]) -> dict:
        dn = FactStoreAdapter.normalize_dn(dn)
        if dn not in self.documents:
            raise DomainNotEnlistedError(dn)
        document = copy.deepcopy(self.documents[dn])
        if update_fn(document) is not False:
            self.documents[dn] = document
            self.writes += 1
        return document

    def document(self, dn: str) -> dict:
        return self.documents[FactStoreAdapter.normalize_dn(dn)]


class RecordingOutputs:
    def __init__(self) -> None:
        self.dispatches: list[Envelope] = []
        self.finishes: list[Envelope] = []
        self.tracked: list[tuple[str, str]] = []
        self.late: list[Envelope] = []

    def publish_dispatch(self, envelope: Envelope) -> None:
        self.dispatches.append(envelope)

    def publish_finish(self, envelope: Envelope) -> None:
        self.finishes.append(envelope)

    def track_domain_flow(self, domain: str, flow_version: str) -> None:
        self.tracked.append((domain, flow_version))

    def record_late_result_drop(self, envelope: Envelope, *, flow_version: str | None = None) -> None:
        self.late.append(envelope)

    def dispatched_nodes(self) -> list[str]:
        return [envelope.data["node_id"] for envelope in self.dispatches]


class Records:
    """Builds input records with increasing offsets, like a real partition."""

    def __init__(self, domain: str = "Example.com", correlation_id: str = "corr-1") -> None:
        self.domain = domain
        self.correlation_id = correlation_id
        self._offsets: dict[str, int] = {}

    def enlist(self, args: dict | None = None) -> KafkaRecord:
        return self._record("thor.enlist", "domain.enlist", {"origin": "feed:test", "args": args or {}})

    def result(self, service: str, facts: dict | None = None, outcome: str = "success", **identity: Any) -> KafkaRecord:
        error = {"code": "boom", "message": "failed"} if outcome == "error" else None
        return self._record(
            f"thor.result.{service}",
            "service.result",
            {
                "node_id": f"task:{service}",
                "service": service,
                "outcome": outcome,
                "facts": facts or {},
                "error": error,
                "attempts": 1,
                **identity,
            },
        )

    def _record(self, topic: str, message_type: str, data: dict) -> KafkaRecord:
        offset = self._offsets.get(topic, -1) + 1
        self._offsets[topic] = offset
        envelope = Envelope(
            type=message_type,
            schema_version=1,
            correlation_id=self.correlation_id,
            domain=self.domain,
            occurred_at="2026-08-19T09:30:00Z",
            data=data,
        )
        return KafkaRecord(envelope=envelope, topic=topic, partition=0, offset=offset)


def task(service: str, *, wait: list[str], produces: list[str], **extra: Any) -> dict:
    return {
        "id": f"task:{service}",
        "kind": "task",
        "service": service,
        "scatter_context": None,
        "wait_for_facts": wait,
        "wait_for_settled": [],
        "scope": None,
        "produces": produces,
        **extra,
    }


def gate(
    name: str, *, after: list[str], condition: dict, case: str | None = None, wait: list[str] | None = None
) -> dict:
    return {
        "id": f"gate:{name}",
        "kind": "gate",
        "wait_for_facts": wait or [],
        "wait_for_settled": after,
        "scope": None,
        "produces": [f"gate-pass:{name}"],
        "case": case,
        "condition": condition,
        "on_pass": f"gate-pass:{name}",
        "on_halt": case or "halted",
    }


def artifact(version: str, nodes: list[dict]) -> dict:
    return {"schema_version": 1, "version": version, "nodes": nodes, "triggers": {}}


def staged_flow(version: str = "v1") -> dict:
    """Collector and classifier, a gate on the score, then a report step."""
    return artifact(
        version,
        [
            task("dns", wait=["dn"], produces=["a_records"], scope="dns", args={"timeout": 5}),
            task("lex", wait=["dn"], produces=["lex_score"]),
            gate(
                "lex",
                after=["task:dns", "task:lex"],
                condition={"op": "eval", "key": "lex_score", "gte": 0.9},
                case="malicious",
            ),
            task("report", wait=["dns", "gate-pass:lex"], produces=["summary"]),
        ],
    )
