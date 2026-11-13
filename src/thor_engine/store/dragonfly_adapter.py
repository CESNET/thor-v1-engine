import json
import logging
import time
from typing import Any, Callable, List, Optional, Union

import redis
from redis.exceptions import WatchError

from .adapter import DOMAIN_KEY_PREFIX, FactStoreAdapter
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

TERMINAL_STATES = frozenset({"halted", "exhausted"})

TERMINAL_NODE_STATES = frozenset({"done", "failed", "skipped"})


def _dumps(doc: dict) -> str:
    return json.dumps(doc, separators=(",", ":"), ensure_ascii=False)


class DragonflyFactStoreAdapter(FactStoreAdapter):

    def __init__(
        self,
        url: str = "redis://localhost:6379",
        metrics: Optional[MetricsCollector] = None,
        client: Optional[redis.Redis] = None,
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

    def close(self) -> None:
        self._client.close()


    def _domain_key(self, dn: str) -> str:
        return f"{DOMAIN_KEY_PREFIX}{dn}"


    def _read_document(self, dn: str) -> dict:
        raw = self._client.get(self._domain_key(dn))
        if raw is None:
            raise DomainNotEnlistedError(f"Domain '{dn}' is not enlisted.")
        return json.loads(raw)

    def _update(
        self,
        dn: str,
        update_fn: Callable[[dict], None],
        settled_at: Optional[float] = None,
    ) -> dict:
        """Read-modify-write one document under WATCH.

        A document that becomes terminal in this update is indexed for
        eviction in the same transaction, whichever API made it terminal.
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
                    update_fn(doc)
                    pipe.multi()
                    pipe.set(key, _dumps(doc))
                    if not was_terminal and doc.get("state") in TERMINAL_STATES:
                        score = settled_at if settled_at is not None else time.time()
                        pipe.zadd(SETTLED_ZSET, {dn: score})
                    pipe.execute()
                    return doc
                except WatchError:
                    continue

    def apply_document_update(self, dn: str, update_fn) -> dict:
        return self._update(self.normalize_dn(dn), update_fn)


    def enlist_domain(self, dn: str, origin: str, args: dict, enlisted_at: str, flow_version: str) -> None:
        dn = self.normalize_dn(dn)
        doc = {
            "dn": dn,
            "origin": origin,
            "args": args or {},
            "enlisted_at": enlisted_at,
            "flow_version": flow_version,
            "settled": {},
            "state": "running",
            "verdict": None,
            "verdict_threat": None,
            "verdict_at": None,
            "verdict_gate": None,
            "verdict_case": None,
            "verdict_flow_version": None,
        }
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
                    f"Domain '{dn}' is terminal ('{existing_state}'); "
                    "state cannot be changed via set_domain_document."
                )
            current.clear()
            current.update(doc)

        self.apply_document_update(dn, _apply)


    def get_node_state(self, dn: str, node_id: str) -> Optional[str]:
        entry = self._read_document(self.normalize_dn(dn)).get("settled", {}).get(node_id)
        if entry is None:
            return None
        if isinstance(entry, dict):
            return entry.get("status")
        return entry

    def set_node_state(self, dn: str, node_id: str, state: Union[str, dict],
                       at: Optional[str] = None, attempts: Optional[int] = None) -> None:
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

    def get_node_settlement(self, dn: str, node_id: str) -> Optional[dict]:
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
        verdict: Optional[str] = None,
        verdict_threat: Optional[str] = None,
        verdict_at: Optional[str] = None,
        verdict_gate: Optional[str] = None,
        verdict_case: Optional[str] = None,
        verdict_flow_version: Optional[str] = None,
        settled_at: Optional[float] = None,
    ) -> None:
        if state not in TERMINAL_STATES:
            raise ValueError(f"Invalid terminal state: {state}")

        dn = self.normalize_dn(dn)
        settled_time = settled_at if settled_at is not None else time.time()

        def _apply(doc: dict) -> None:
            current = doc.get("state")
            if current in TERMINAL_STATES:
                raise FactOverwriteError(
                    f"Domain '{dn}' is already in terminal state '{current}'."
                )
            doc["state"] = state
            doc["verdict"] = verdict
            doc["verdict_threat"] = verdict_threat
            doc["verdict_at"] = verdict_at if verdict_at else time.strftime(
                "%Y-%m-%dT%H:%M:%SZ", time.gmtime(settled_time)
            )
            doc["verdict_gate"] = verdict_gate
            doc["verdict_case"] = verdict_case
            doc["verdict_flow_version"] = (
                verdict_flow_version if verdict_flow_version else doc.get("flow_version")
            )

        self._update(dn, _apply, settled_at=settled_time)
        if self.metrics:
            self.metrics.increment("settlements")

    def get_expired_domains(self, current_time: float, ttl: float) -> List[str]:
        return self._client.zrangebyscore(SETTLED_ZSET, "-inf", f"({current_time - ttl}")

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
                            "Evict refused: domain '%s' is '%s' (new enlistment); "
                            "removing stale index member only.", dn, doc_state,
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
