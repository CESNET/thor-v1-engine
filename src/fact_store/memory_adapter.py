import copy
import logging
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Union

from adapter import FactStoreAdapter
from exceptions import (
    DomainNotEnlistedError,
    FactOverwriteError,
    ReenlistError,
)
from metrics import MetricsCollector
from path_helper import get_by_path, set_by_path

logger = logging.getLogger("thor_store.memory_adapter")

TERMINAL_STATES = ("halted", "exhausted")


class MemoryFactStoreAdapter(FactStoreAdapter):

    def __init__(self, metrics: Optional[MetricsCollector] = None):
        super().__init__(metrics)
        self._store: Dict[str, dict] = {}
        self._settled_times: Dict[str, float] = {}
        self._lock = threading.RLock()

    def enlist_domain(self, dn: str, origin: str, args: dict, enlisted_at: str, flow_version: str) -> None:
        dn = self.normalize_dn(dn)
        with self._lock:
            if dn in self._store:
                if self.metrics:
                    self.metrics.increment("re_enlistment_rejected")
                raise ReenlistError(f"Domain '{dn}' is already registered.")

            self._store[dn] = {
                "dn": dn,
                "origin": origin,
                "args": copy.deepcopy(args or {}),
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
            if self.metrics:
                self.metrics.increment("enlistments")

    def get_fact(self, dn: str, path: str) -> Any:
        dn = self.normalize_dn(dn)
        with self._lock:
            if dn not in self._store:
                raise DomainNotEnlistedError(f"Domain '{dn}' is not enlisted.")
            return copy.deepcopy(get_by_path(self._store[dn], path))

    def set_fact(self, dn: str, path: str, value: Any) -> None:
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
        dn = self.normalize_dn(dn)
        with self._lock:
            if dn not in self._store:
                raise DomainNotEnlistedError(f"Domain '{dn}' is not enlisted.")
            return copy.deepcopy(self._store[dn])

    def set_domain_document(self, dn: str, doc: dict) -> None:
        dn = self.normalize_dn(dn)
        with self._lock:
            if dn not in self._store:
                raise DomainNotEnlistedError(f"Domain '{dn}' is not enlisted.")
            existing_state = self._store[dn].get("state")
            new_state = doc.get("state")
            if existing_state in TERMINAL_STATES and new_state != existing_state:
                raise FactOverwriteError(
                    f"Domain '{dn}' is terminal ('{existing_state}'); "
                    "state cannot be changed via set_domain_document."
                )
            self._store[dn] = copy.deepcopy(doc)

    def get_node_state(self, dn: str, node_id: str) -> Optional[str]:
        dn = self.normalize_dn(dn)
        with self._lock:
            if dn not in self._store:
                raise DomainNotEnlistedError(f"Domain '{dn}' is not enlisted.")
            entry = self._store[dn].get("settled", {}).get(node_id)
            if entry is None:
                return None
            if isinstance(entry, dict):
                return entry.get("status")
            return entry

    def set_node_state(self, dn: str, node_id: str, state: Union[str, dict],
                       at: Optional[str] = None, attempts: Optional[int] = None) -> None:
        dn = self.normalize_dn(dn)
        with self._lock:
            if dn not in self._store:
                raise DomainNotEnlistedError(f"Domain '{dn}' is not enlisted.")

            settled_map = self._store[dn].setdefault("settled", {})
            if isinstance(state, dict):
                settled_map[node_id] = copy.deepcopy(state)
            else:
                existing = settled_map.get(node_id)
                entry = dict(existing) if isinstance(existing, dict) else {}
                entry["status"] = state
                if at:
                    entry["at"] = at
                if attempts is not None:
                    entry["attempts"] = attempts
                elif "attempts" not in entry:
                    entry["attempts"] = 1
                settled_map[node_id] = entry

            if self.metrics:
                self.metrics.increment("node_state_updates")

    def get_node_settlement(self, dn: str, node_id: str) -> Optional[dict]:
        dn = self.normalize_dn(dn)
        with self._lock:
            if dn not in self._store:
                raise DomainNotEnlistedError(f"Domain '{dn}' is not enlisted.")
            entry = self._store[dn].get("settled", {}).get(node_id)
            return copy.deepcopy(entry) if entry is not None else None

    def set_node_settlement(self, dn: str, node_id: str, settlement: dict) -> None:
        dn = self.normalize_dn(dn)
        with self._lock:
            if dn not in self._store:
                raise DomainNotEnlistedError(f"Domain '{dn}' is not enlisted.")
            self._store[dn].setdefault("settled", {})[node_id] = copy.deepcopy(settlement)
            if self.metrics:
                self.metrics.increment("node_state_updates")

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

        with self._lock:
            if dn not in self._store:
                raise DomainNotEnlistedError(f"Domain '{dn}' is not enlisted.")

            doc = self._store[dn]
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

            self._settled_times[dn] = settled_time
            if self.metrics:
                self.metrics.increment("settlements")

    def get_expired_domains(self, current_time: float, ttl: float) -> List[str]:
        with self._lock:
            expired = []
            for dn, settled_time in list(self._settled_times.items()):
                if (current_time - settled_time) > ttl:
                    expired.append(dn)
            return expired

    def evict_domain(self, dn: str) -> None:
        dn = self.normalize_dn(dn)
        with self._lock:
            doc = self._store.get(dn)
            if doc is None:
                self._settled_times.pop(dn, None)
                return
            if doc.get("state") not in TERMINAL_STATES:
                logger.warning(
                    "Evict refused: domain '%s' is '%s' (new enlistment); "
                    "removing stale index entry only.", dn, doc.get("state"),
                )
                self._settled_times.pop(dn, None)
                return
            del self._store[dn]
            self._settled_times.pop(dn, None)
            if self.metrics:
                self.metrics.increment("evictions")

    def apply_document_update(self, dn: str, update_fn: Callable[[dict], None]) -> dict:
        dn = self.normalize_dn(dn)
        with self._lock:
            if dn not in self._store:
                raise DomainNotEnlistedError(f"Domain '{dn}' is not enlisted.")
            draft = copy.deepcopy(self._store[dn])
            update_fn(draft)
            self._store[dn] = copy.deepcopy(draft)
            return draft
