"""Service timeouts: a dispatch without a result in time fails its node (SPEC: Timeout rule)."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from datetime import datetime
from typing import Protocol

from thor_engine.flow import FlowRegistry
from thor_engine.kafka_transport import Envelope, utc_timestamp
from thor_engine.scheduler import MESSAGE_SCHEMA_VERSION, RUNNING
from thor_engine.store import DomainNotEnlistedError, DragonflyFactStoreAdapter

log = logging.getLogger(__name__)

CLAIM_LIMIT = 100


class TimeoutOutputs(Protocol):
    def publish_timeout(self, envelope: Envelope) -> None: ...

    def flush(self) -> None: ...


class TimeoutSweeper:
    """Sends a timeout result for every dispatch that is past its deadline.

    The result goes through Kafka like the service's own would, so the engine
    that owns the domain applies it in order and replays it after a crash. A
    deadline is claimed for ``lease`` seconds, so one engine sends it, and it
    is sent again if its result has not been applied by then.
    """

    def __init__(
        self,
        flows: FlowRegistry,
        store: DragonflyFactStoreAdapter,
        *,
        interval: float = 1.0,
        lease: float = 60.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._flows = flows
        self._store = store
        self._interval = interval
        self._lease = lease
        self._clock = clock
        self._next_sweep = 0.0

    def sweep(self, outputs: TimeoutOutputs) -> int:
        """Send the timeout results that are due; return how many were sent."""
        now = self._clock()
        if now < self._next_sweep:
            return 0
        claimed = self._store.claim_expired_deadlines(now, self._lease, CLAIM_LIMIT)
        if len(claimed) < CLAIM_LIMIT:
            # Otherwise more are due: sweep again after the next batch.
            self._next_sweep = now + self._interval
        results = [result for dn, node_id in claimed if (result := self._timeout_result(dn, node_id, now)) is not None]
        for result in results:
            outputs.publish_timeout(result)
        if results:
            outputs.flush()
        return len(results)

    def _timeout_result(self, dn: str, node_id: str, now: float) -> Envelope | None:
        try:
            doc = self._store.get_document(dn)
        except DomainNotEnlistedError:
            doc = {}
        entry = doc.get("settled", {}).get(node_id, {})
        if entry.get("status") != RUNNING or "deadline" not in entry:
            self._store.forget_deadline(dn, node_id)
            return None
        if datetime.fromisoformat(entry["deadline"]).timestamp() > now:
            return None  # a replayed dispatch moved the deadline after the claim
        flow = self._flows.get(doc["flow_version"])
        if flow is None:
            log.warning("cannot time out %s of %s: flow %s is not loaded", node_id, dn, doc["flow_version"])
            return None
        node = flow.nodes[node_id]
        log.warning("%s of %s got no result within %g ms, failing it", node_id, dn, node.timeout_ms)
        return Envelope(
            type="service.result",
            schema_version=MESSAGE_SCHEMA_VERSION,
            correlation_id=doc["engine"]["correlation_id"],
            domain=dn,
            occurred_at=utc_timestamp(),
            data={
                "node_id": node_id,
                "index_path": [],
                "flow_version": doc["flow_version"],
                "service": node.service,
                "outcome": "error",
                "facts": {},
                "error": {"code": "timeout", "message": f"no result within {node.timeout_ms:g} ms"},
                "attempts": 1,
                # Ties the timeout to this dispatch; the engine ignores it once the dispatch is re-sent.
                "deadline": entry["deadline"],
            },
        )
