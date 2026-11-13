import logging
from abc import ABC, abstractmethod
from collections.abc import Callable
from typing import Any

from .exceptions import FactOverwriteError
from .metrics import MetricsCollector
from .path_helper import set_by_path

logger = logging.getLogger("thor_store.adapter")

DOMAIN_KEY_PREFIX = "thor:domain:"


def new_domain_document(dn: str, origin: str, args: dict | None, enlisted_at: str, flow_version: str) -> dict:
    """The document a freshly enlisted domain starts with."""
    return {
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


class FactStoreAdapter(ABC):
    def __init__(self, metrics: MetricsCollector | None = None) -> None:
        self.metrics = metrics

    @staticmethod
    def normalize_dn(dn: str) -> str:
        return dn.strip().lower()

    @classmethod
    def store_key(cls, dn: str) -> str:
        """Key of the domain document, as published in domain.finish."""
        return f"{DOMAIN_KEY_PREFIX}{cls.normalize_dn(dn)}"

    @abstractmethod
    def enlist_domain(self, dn: str, origin: str, args: dict | None, enlisted_at: str, flow_version: str) -> None:
        pass

    @abstractmethod
    def get_fact(self, dn: str, path: str) -> Any:
        pass

    @abstractmethod
    def set_fact(self, dn: str, path: str, value: Any) -> None:
        pass

    @abstractmethod
    def get_domain_document(self, dn: str) -> dict:
        pass

    @abstractmethod
    def set_domain_document(self, dn: str, doc: dict) -> None:
        pass

    @abstractmethod
    def get_node_state(self, dn: str, node_id: str) -> str | None:
        pass

    @abstractmethod
    def set_node_state(
        self, dn: str, node_id: str, state: str | dict, at: str | None = None, attempts: int | None = None
    ) -> None:
        pass

    @abstractmethod
    def get_node_settlement(self, dn: str, node_id: str) -> dict | None:
        pass

    @abstractmethod
    def set_node_settlement(self, dn: str, node_id: str, settlement: dict) -> None:
        pass

    def get_scatter_instance_state(self, dn: str, node_id: str, idx: int) -> str | None:
        return self.get_node_state(dn, f"node_state:{node_id}:{idx}")

    def set_scatter_instance_state(
        self, dn: str, node_id: str, idx: int, state: str | dict, at: str | None = None, attempts: int | None = None
    ) -> None:
        self.set_node_state(dn, f"node_state:{node_id}:{idx}", state, at=at, attempts=attempts)

    def is_scatter_settled(self, dn: str, node_id: str, total_instances: int) -> bool:
        if total_instances <= 0:
            return True
        terminal_states = {"done", "failed", "skipped"}
        for idx in range(total_instances):
            state = self.get_scatter_instance_state(dn, node_id, idx)
            if state not in terminal_states:
                return False
        return True

    @abstractmethod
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
        pass

    @abstractmethod
    def get_expired_domains(self, current_time: float, ttl: float) -> list[str]:
        pass

    @abstractmethod
    def evict_domain(self, dn: str) -> None:
        pass

    @abstractmethod
    def apply_document_update(self, dn: str, update_fn: Callable[[dict], bool | None]) -> dict:
        pass

    def apply_result(self, dn: str, scope: str | None, facts: dict) -> None:
        prefix = f"{scope}." if scope else ""
        written = 0
        duplicates = 0

        def _apply(doc: dict) -> None:
            nonlocal written, duplicates
            written, duplicates = 0, 0
            for key, value in facts.items():
                path = f"{prefix}{key}"
                try:
                    set_by_path(doc, path, value)
                except FactOverwriteError:
                    logger.warning("Duplicate fact dropped (contract violation): %s/%s", dn, path)
                    duplicates += 1
                else:
                    written += 1

        self.apply_document_update(dn, _apply)

        if self.metrics:
            if written:
                self.metrics.increment("fact_writes", written)
            if duplicates:
                self.metrics.increment("fact_overwrite_errors", duplicates)
