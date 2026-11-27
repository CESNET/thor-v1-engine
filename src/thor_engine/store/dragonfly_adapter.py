import json
import logging
import time
from collections.abc import Callable
from datetime import datetime
from typing import Any, cast

import redis
from redis.exceptions import WatchError

from .adapter import DOMAIN_KEY_PREFIX, FactStoreAdapter, new_domain_document
from .exceptions import (
    DomainNotEnlistedError,
    FactOverwriteError,
    FactStoreError,
    ReenlistError,
)
from .metrics import MetricsCollector
from .path_helper import get_by_path, set_by_path

logger = logging.getLogger("thor_store.dragonfly_adapter")

SETTLED_ZSET = "thor:settled_domains"

# Running nodes by deadline, as JSON [dn, node_id] members scored by epoch seconds.
DEADLINE_ZSET = "thor:deadlines"

# Hands out expired deadlines and pushes them back by a lease, so a deadline is
# timed out by one engine at a time and retried if that engine dies.
_CLAIM_EXPIRED = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[3]))
for _, member in ipairs(due) do redis.call('ZADD', KEYS[1], ARGV[2], member) end
return due
"""

TERMINAL_STATES = frozenset({"halted", "exhausted"})

TERMINAL_NODE_STATES = frozenset({"done", "failed", "skipped"})


def _deadlines(dn: str, doc: dict) -> dict[str, float]:
    """Deadline index entries of a document: its running nodes that have a deadline."""
    if doc.get("state") in TERMINAL_STATES:
        return {}
    return {
        json.dumps([dn, node_id]): datetime.fromisoformat(entry["deadline"]).timestamp()
        for node_id, entry in doc.get("settled", {}).items()
        if entry.get("status") == "running" and "deadline" in entry
    }


def _dumps(doc: dict) -> str:
    # ASCII escaping keeps any string encodable; NaN/Infinity would make the
    # document unreadable for every other JSON consumer.
    return json.dumps(doc, separators=(",", ":"), allow_nan=False)


class DragonflyFactStoreAdapter(FactStoreAdapter):
    def __init__(
        self,
        url: str = "redis://localhost:6379",
        metrics: MetricsCollector | None = None,
        client: redis.Redis | None = None,
        timeout: float = 5.0,
    ) -> None:
        super().__init__(metrics)
        if client is not None:
            self._client = client
        else:
            # Without timeouts a network partition blocks the engine forever
            # instead of failing the record and letting Kafka replay it.
            self._client = redis.Redis.from_url(
                url,
                decode_responses=True,
                socket_timeout=timeout,
                socket_connect_timeout=timeout,
                health_check_interval=30,
            )
        try:
            self._client.ping()
        except redis.RedisError as exc:
            raise FactStoreError(f"Cannot connect to the fact store: {exc}") from exc
        self._claim_expired = self._client.register_script(_CLAIM_EXPIRED)

    def close(self) -> None:
        self._client.close()

    def _domain_key(self, dn: str) -> str:
        return f"{DOMAIN_KEY_PREFIX}{dn}"

    def get_document(self, dn: str) -> dict:
        return self._read_document(self.normalize_dn(dn))

    def claim_expired_deadlines(self, now: float, lease: float, limit: int = 100) -> list[tuple[str, str]]:
        """(dn, node_id) of running nodes past their deadline, claimed for ``lease`` seconds."""
        members = self._claim_expired(keys=[DEADLINE_ZSET], args=[now, now + lease, limit])
        return [(dn, node_id) for dn, node_id in map(json.loads, members)]

    def restart_deadline(self, dn: str, node_id: str, deadline: float) -> None:
        """Move a running node's deadline; does nothing once the node has settled."""
        self._client.zadd(DEADLINE_ZSET, {json.dumps([self.normalize_dn(dn), node_id]): deadline}, xx=True)

    def forget_deadline(self, dn: str, node_id: str) -> None:
        self._client.zrem(DEADLINE_ZSET, json.dumps([self.normalize_dn(dn), node_id]))

    def _read_document(self, dn: str) -> dict:
        raw = self._client.get(self._domain_key(dn))
        if raw is None:
            raise DomainNotEnlistedError(f"Domain '{dn}' is not enlisted.")
        return json.loads(raw)

    def _update(
        self,
        dn: str,
        update_fn: Callable[[dict], bool | None],
        settled_at: float | None = None,
    ) -> dict:
        """Read-modify-write one document under WATCH.

        A document that becomes terminal in this update is indexed for
        eviction in the same transaction, whichever API made it terminal, and
        the deadline index follows its running nodes the same way.
        An ``update_fn`` that returns ``False`` leaves the document unwritten.
        """
        key = self._domain_key(dn)
        with self._client.pipeline() as pipe:
            while True:
                try:
                    pipe.watch(key)
                    raw = pipe.get(key)
                    if raw is None:
                        raise DomainNotEnlistedError(f"Domain '{dn}' is not enlisted.")
                    doc = json.loads(raw)
                    was_terminal = doc.get("state") in TERMINAL_STATES
                    deadlines = _deadlines(dn, doc)
                    if update_fn(doc) is False:
                        return doc
                    pipe.multi()
                    pipe.set(key, _dumps(doc))
                    if not was_terminal and doc.get("state") in TERMINAL_STATES:
                        score = settled_at if settled_at is not None else time.time()
                        pipe.zadd(SETTLED_ZSET, {dn: score})
                    new_deadlines = _deadlines(dn, doc)
                    if added := {member: at for member, at in new_deadlines.items() if member not in deadlines}:
                        pipe.zadd(DEADLINE_ZSET, added)
                    if removed := deadlines.keys() - new_deadlines.keys():
                        pipe.zrem(DEADLINE_ZSET, *removed)
                    pipe.execute()
                    return doc
                except WatchError:
                    continue

    def apply_document_update(self, dn: str, update_fn: Callable[[dict], bool | None]) -> dict:
        return self._update(self.normalize_dn(dn), update_fn)

    def enlist_domain(self, dn: str, origin: str, args: dict | None, enlisted_at: str, flow_version: str) -> None:
        dn = self.normalize_dn(dn)
        doc = new_domain_document(dn, origin, args, enlisted_at, flow_version)
        if not self._client.set(self._domain_key(dn), _dumps(doc), nx=True):
            if self.metrics:
                self.metrics.increment("re_enlistment_rejected")
            raise ReenlistError(f"Domain '{dn}' is already enlisted.")
        if self.metrics:
            self.metrics.increment("enlistments")

    def get_fact(self, dn: str, path: str) -> Any:
        return get_by_path(self._read_document(self.normalize_dn(dn)), path)

    def set_fact(self, dn: str, path: str, value: Any) -> None:
        dn = self.normalize_dn(dn)

        def _apply(doc: dict) -> None:
            set_by_path(doc, path, value)

        try:
            self.apply_document_update(dn, _apply)
        except FactOverwriteError:
            if self.metrics:
                self.metrics.increment("fact_overwrite_errors")
            raise
        if self.metrics:
            self.metrics.increment("fact_writes")

    def get_domain_document(self, dn: str) -> dict:
        return self._read_document(self.normalize_dn(dn))

    def set_domain_document(self, dn: str, doc: dict) -> None:
        dn = self.normalize_dn(dn)

        def _apply(current: dict) -> None:
            existing_state = current.get("state")
            new_state = doc.get("state")
            if existing_state in TERMINAL_STATES and new_state != existing_state:
                raise FactOverwriteError(
                    f"Domain '{dn}' is terminal ('{existing_state}'); state cannot be changed via set_domain_document."
                )
            current.clear()
            current.update(doc)

        self.apply_document_update(dn, _apply)

    def get_node_state(self, dn: str, node_id: str) -> str | None:
        entry = self._read_document(self.normalize_dn(dn)).get("settled", {}).get(node_id)
        if entry is None:
            return None
        if isinstance(entry, dict):
            return entry.get("status")
        return entry

    def set_node_state(
        self, dn: str, node_id: str, state: str | dict, at: str | None = None, attempts: int | None = None
    ) -> None:
        dn = self.normalize_dn(dn)

        def _apply(doc: dict) -> None:
            settled = doc.setdefault("settled", {})
            if isinstance(state, dict):
                settled[node_id] = state
            else:
                existing = settled.get(node_id)
                entry = dict(existing) if isinstance(existing, dict) else {}
                entry["status"] = state
                if at:
                    entry["at"] = at
                if attempts is not None:
                    entry["attempts"] = attempts
                elif "attempts" not in entry:
                    entry["attempts"] = 1
                settled[node_id] = entry

        self.apply_document_update(dn, _apply)
        if self.metrics:
            self.metrics.increment("node_state_updates")

    def get_node_settlement(self, dn: str, node_id: str) -> dict | None:
        return self._read_document(self.normalize_dn(dn)).get("settled", {}).get(node_id)

    def set_node_settlement(self, dn: str, node_id: str, settlement: dict) -> None:
        dn = self.normalize_dn(dn)

        def _apply(doc: dict) -> None:
            doc.setdefault("settled", {})[node_id] = settlement

        self.apply_document_update(dn, _apply)
        if self.metrics:
            self.metrics.increment("node_state_updates")

    def is_scatter_settled(self, dn: str, node_id: str, total_instances: int) -> bool:
        if total_instances <= 0:
            return True
        settled = self._read_document(self.normalize_dn(dn)).get("settled", {})
        for idx in range(total_instances):
            entry = settled.get(f"node_state:{node_id}:{idx}")
            status = entry.get("status") if isinstance(entry, dict) else entry
            if status not in TERMINAL_NODE_STATES:
                return False
        return True

    def settle_domain(
        self,
        dn: str,
        state: str,
        verdict: str | None = None,
        verdict_threat: str | None = None,
        verdict_at: str | None = None,
        verdict_gate: str | None = None,
        verdict_case: str | None = None,
        verdict_flow_version: str | None = None,
        settled_at: float | None = None,
    ) -> None:
        if state not in TERMINAL_STATES:
            raise ValueError(f"Invalid terminal state: {state}")

        dn = self.normalize_dn(dn)
        settled_time = settled_at if settled_at is not None else time.time()

        def _apply(doc: dict) -> None:
            current = doc.get("state")
            if current in TERMINAL_STATES:
                raise FactOverwriteError(f"Domain '{dn}' is already in terminal state '{current}'.")
            doc["state"] = state
            doc["verdict"] = verdict
            doc["verdict_threat"] = verdict_threat
            doc["verdict_at"] = (
                verdict_at if verdict_at else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(settled_time))
            )
            doc["verdict_gate"] = verdict_gate
            doc["verdict_case"] = verdict_case
            doc["verdict_flow_version"] = verdict_flow_version if verdict_flow_version else doc.get("flow_version")

        self._update(dn, _apply, settled_at=settled_time)
        if self.metrics:
            self.metrics.increment("settlements")

    def get_expired_domains(self, current_time: float, ttl: float) -> list[str]:
        return cast(list[str], self._client.zrangebyscore(SETTLED_ZSET, "-inf", f"({current_time - ttl}"))

    def evict_domain(self, dn: str) -> None:
        dn = self.normalize_dn(dn)
        key = self._domain_key(dn)

        with self._client.pipeline() as pipe:
            while True:
                try:
                    pipe.watch(key)
                    raw = pipe.get(key)
                    if raw is None:
                        pipe.multi()
                        pipe.zrem(SETTLED_ZSET, dn)
                        pipe.execute()
                        return

                    doc_state = json.loads(raw).get("state")
                    if doc_state not in TERMINAL_STATES:
                        logger.warning(
                            "Evict refused: domain '%s' is '%s' (new enlistment); removing stale index member only.",
                            dn,
                            doc_state,
                        )
                        pipe.multi()
                        pipe.zrem(SETTLED_ZSET, dn)
                        pipe.execute()
                        return

                    pipe.multi()
                    pipe.delete(key)
                    pipe.zrem(SETTLED_ZSET, dn)
                    pipe.execute()
                    if self.metrics:
                        self.metrics.increment("evictions")
                    return
                except WatchError:
                    continue
