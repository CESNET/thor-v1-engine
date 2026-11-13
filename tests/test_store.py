import logging
import threading
import time
import unittest

import redis
from store_support import TEST_URL, create_test_adapter, flush_test_store

from thor_engine.store.adapter import FactStoreAdapter
from thor_engine.store.dragonfly_adapter import DragonflyFactStoreAdapter
from thor_engine.store.evictor import StaleDomainEvictor
from thor_engine.store.exceptions import (
    DomainNotEnlistedError,
    FactNotFoundError,
    FactOverwriteError,
    InvalidPathError,
    ReenlistError,
)
from thor_engine.store.metrics import MetricsCollector

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")


class TestDragonflyFactStoreAdapter(unittest.TestCase):
    def setUp(self) -> None:
        self.metrics = MetricsCollector()
        self.adapter = create_test_adapter(metrics=self.metrics)
        self.addCleanup(self.adapter.close)

    def settlement(self, dn: str, node_id: str) -> dict:
        settlement = self.adapter.get_node_settlement(dn, node_id)
        assert settlement is not None
        return settlement

    def test_enlist_and_base_facts(self) -> None:
        dn = "google.com"
        args = {"force": True, "depth": 2}
        enlisted_at = "2026-07-27T11:16:58Z"
        flow_version = "v1-abc"

        self.adapter.enlist_domain(dn, "api", args, enlisted_at, flow_version)

        self.assertEqual(self.adapter.get_fact(dn, "dn"), dn)
        self.assertEqual(self.adapter.get_fact(dn, "origin"), "api")
        self.assertEqual(self.adapter.get_fact(dn, "args.force"), True)
        self.assertEqual(self.adapter.get_fact(dn, "args.depth"), 2)
        self.assertEqual(self.adapter.get_fact(dn, "enlisted_at"), enlisted_at)
        self.assertEqual(self.adapter.get_fact(dn, "flow_version"), flow_version)

        with self.assertRaises(ReenlistError):
            self.adapter.enlist_domain(dn, "feed", {}, enlisted_at, flow_version)

        self.assertEqual(self.metrics.get_value("re_enlistment_rejected"), 1)
        self.assertEqual(self.metrics.get_value("fact_overwrite_errors"), 0)
        self.assertEqual(self.metrics.get_value("enlistments"), 1)
        self.assertEqual(self.adapter.get_fact(dn, "origin"), "api")

    def test_base_facts_detached_from_caller(self) -> None:
        dn = "aliasing.com"
        args = {"force": True}
        self.adapter.enlist_domain(dn, "api", args, "now", "v1")
        args["force"] = False
        self.assertEqual(self.adapter.get_fact(dn, "args.force"), True)

        ips = [{"ip": "1.1.1.1"}]
        self.adapter.set_fact(dn, "dns.ip_addresses", ips)
        ips[0]["ip"] = "9.9.9.9"
        self.assertEqual(self.adapter.get_fact(dn, "dns.ip_addresses.0.ip"), "1.1.1.1")

        doc = self.adapter.get_domain_document(dn)
        doc["args"]["injected"] = True
        with self.assertRaises(FactNotFoundError):
            self.adapter.get_fact(dn, "args.injected")

        retrieved = self.adapter.get_fact(dn, "dns.ip_addresses")
        retrieved[0]["ip"] = "8.8.4.4"
        self.assertEqual(self.adapter.get_fact(dn, "dns.ip_addresses.0.ip"), "1.1.1.1")

    def test_get_fact_paths_and_errors(self) -> None:
        dn = "paths.com"
        self.adapter.enlist_domain(dn, "api", {"a": 1}, "now", "v1")
        self.adapter.set_fact(dn, "dns.cname", {"value": "edge.example.net"})

        doc = self.adapter.get_fact(dn, "")
        self.assertEqual(doc["dn"], dn)

        with self.assertRaises(DomainNotEnlistedError):
            self.adapter.get_fact("missing.com", "dn")
        with self.assertRaises(DomainNotEnlistedError):
            self.adapter.set_fact("missing.com", "x", 1)
        with self.assertRaises(FactNotFoundError):
            self.adapter.get_fact(dn, "dns.missing")
        with self.assertRaises(FactNotFoundError):
            self.adapter.get_fact(dn, "dns.cname.valueee")
        with self.assertRaises(InvalidPathError):
            self.adapter.get_fact(dn, "dns.cname.value.deep")
        with self.assertRaises(InvalidPathError):
            self.adapter.get_fact(dn, "args.a.sub")

    def test_document_shape_and_no_facts_wrapper(self) -> None:
        dn = "doc-shape.com"
        self.adapter.enlist_domain(dn, "feed:alexa", {"mx": True}, "2026-08-19T09:30:00Z", "h4x1")

        doc = self.adapter.get_domain_document(dn)
        self.assertNotIn("facts", doc)
        self.assertEqual(doc["dn"], dn)
        self.assertEqual(doc["origin"], "feed:alexa")
        self.assertEqual(doc["args"], {"mx": True})
        self.assertEqual(doc["enlisted_at"], "2026-08-19T09:30:00Z")
        self.assertEqual(doc["flow_version"], "h4x1")
        self.assertEqual(doc["state"], "running")
        self.assertEqual(doc["settled"], {})
        self.assertIsNone(doc["verdict"])

        self.adapter.enlist_domain("doc-shape2.com", "api", None, "t", "v1")
        self.assertEqual(self.adapter.get_fact("doc-shape2.com", "args"), {})

    def test_domain_lowercase_normalization(self) -> None:
        dn = "ExamPLE.CoM"
        self.adapter.enlist_domain(dn, "api", {}, "now", "v1")

        self.assertEqual(self.adapter.get_fact("example.com", "dn"), "example.com")
        self.assertEqual(self.adapter.get_fact("EXAMPLE.COM", "dn"), "example.com")
        self.assertEqual(self.adapter.get_fact("  example.com  ", "dn"), "example.com")

    def test_reserved_namespaces_protected_by_immutability(self) -> None:
        dn = "reserved.com"
        self.adapter.enlist_domain(dn, "api", {}, "now", "v1")
        for reserved in (
            "dn",
            "origin",
            "args",
            "enlisted_at",
            "flow_version",
            "state",
            "verdict",
            "verdict_threat",
            "verdict_at",
            "verdict_gate",
            "verdict_case",
            "verdict_flow_version",
            "settled",
        ):
            with self.assertRaises(FactOverwriteError):
                self.adapter.set_fact(dn, reserved, "evil")

    def test_dot_path_writes_and_immutability(self) -> None:
        dn = "example.org"
        self.adapter.enlist_domain(dn, "manual", {}, "now", "v1")

        ips = [{"ip": "1.1.1.1"}, {"ip": "8.8.8.8"}]
        self.adapter.set_fact(dn, "dns.ip_addresses", ips)

        retrieved_ips = self.adapter.get_fact(dn, "dns.ip_addresses")
        self.assertEqual(retrieved_ips[0]["ip"], "1.1.1.1")
        self.assertEqual(retrieved_ips[1]["ip"], "8.8.8.8")

        self.adapter.set_fact(dn, "dns.ip_addresses.0.rtt.avg", 4.5)
        self.adapter.set_fact(dn, "dns.ip_addresses.1.rtt.avg", 12.1)

        self.assertEqual(self.adapter.get_fact(dn, "dns.ip_addresses.0.rtt.avg"), 4.5)
        self.assertEqual(self.adapter.get_fact(dn, "dns.ip_addresses.1.rtt.avg"), 12.1)

        with self.assertRaises(FactOverwriteError):
            self.adapter.set_fact(dn, "dns.ip_addresses.0.rtt.avg", 5.0)
        with self.assertRaises(FactOverwriteError):
            self.adapter.set_fact(dn, "dns.ip_addresses", [])

        self.assertEqual(self.adapter.get_fact(dn, "dns.ip_addresses.0.rtt.avg"), 4.5)

        with self.assertRaises(InvalidPathError):
            self.adapter.set_fact(dn, "dns.ip_addresses.5.rtt", {})
        with self.assertRaises(InvalidPathError):
            self.adapter.set_fact(dn, "dns.ip_addresses.abc.rtt", {})
        with self.assertRaises(InvalidPathError):
            self.adapter.set_fact(dn, "dns.ip_addresses.0.rtt.avg.sub", 1)

        with self.assertRaises(InvalidPathError):
            self.adapter.set_fact(dn, "fresh.scope.5", 1)
        with self.assertRaises(FactNotFoundError):
            self.adapter.get_fact(dn, "fresh")

        self.assertEqual(self.metrics.get_value("fact_writes"), 3)
        self.assertEqual(self.metrics.get_value("fact_overwrite_errors"), 2)

    def test_node_states_and_scatter_settlement(self) -> None:
        dn = "test-node.com"
        self.adapter.enlist_domain(dn, "feed", {}, "now", "v1")

        self.adapter.set_node_state(dn, "task:lex_clf_1", "pending")
        self.assertEqual(self.adapter.get_node_state(dn, "task:lex_clf_1"), "pending")
        self.adapter.set_node_state(dn, "task:lex_clf_1", "dispatched")
        self.assertEqual(self.adapter.get_node_state(dn, "task:lex_clf_1"), "dispatched")
        self.adapter.set_node_state(dn, "task:lex_clf_1", "done")
        self.assertEqual(self.adapter.get_node_state(dn, "task:lex_clf_1"), "done")

        scatter_id = "scatter:ping"
        self.adapter.set_scatter_instance_state(dn, scatter_id, 0, "pending", attempts=4)
        self.adapter.set_scatter_instance_state(dn, scatter_id, 1, "dispatched")

        self.assertEqual(self.adapter.get_scatter_instance_state(dn, scatter_id, 0), "pending")
        self.assertEqual(self.settlement(dn, f"node_state:{scatter_id}:0")["attempts"], 4)

        self.assertFalse(self.adapter.is_scatter_settled(dn, scatter_id, 2))

        self.adapter.set_scatter_instance_state(dn, scatter_id, 0, "done")
        self.assertEqual(self.settlement(dn, f"node_state:{scatter_id}:0")["attempts"], 4)
        self.assertFalse(self.adapter.is_scatter_settled(dn, scatter_id, 2))

        self.adapter.set_scatter_instance_state(dn, scatter_id, 1, "failed")
        self.assertTrue(self.adapter.is_scatter_settled(dn, scatter_id, 2))
        self.assertFalse(self.adapter.is_scatter_settled(dn, scatter_id, 3))
        self.assertTrue(self.adapter.is_scatter_settled(dn, scatter_id, 0))

    def test_node_state_attempts_and_at_preserved(self) -> None:
        dn = "attempts.com"
        self.adapter.enlist_domain(dn, "feed", {}, "now", "v1")

        self.adapter.set_node_state(dn, "task:lex_1", "dispatched", at="2026-08-19T09:30:00Z", attempts=3)
        self.adapter.set_node_state(dn, "task:lex_1", "failed", at="2026-08-19T09:30:05Z")

        settlement = self.settlement(dn, "task:lex_1")
        self.assertEqual(settlement["status"], "failed")
        self.assertEqual(settlement["attempts"], 3)
        self.assertEqual(settlement["at"], "2026-08-19T09:30:05Z")

        self.adapter.set_node_state(dn, "task:lex_1", "done", attempts=7)
        settlement = self.settlement(dn, "task:lex_1")
        self.assertEqual(settlement["attempts"], 7)
        self.assertEqual(settlement["at"], "2026-08-19T09:30:05Z")

        self.adapter.set_node_state(dn, "task:lex_2", "pending")
        self.assertEqual(self.settlement(dn, "task:lex_2")["attempts"], 1)

        self.assertIsNone(self.adapter.get_node_state(dn, "task:unknown"))
        self.assertIsNone(self.adapter.get_node_settlement(dn, "task:unknown"))

    def test_settled_map_and_node_settlement_details(self) -> None:
        dn = "settled-details.com"
        self.adapter.enlist_domain(dn, "feed", {}, "now", "v1")

        settlement_data = {
            "status": "done",
            "at": "2026-08-19T09:30:01Z",
            "attempts": 1,
        }
        self.adapter.set_node_settlement(dn, "task:lex_clf_1", settlement_data)

        retrieved = self.settlement(dn, "task:lex_clf_1")
        self.assertEqual(retrieved, settlement_data)
        self.assertEqual(self.adapter.get_node_state(dn, "task:lex_clf_1"), "done")
        self.assertEqual(self.adapter.get_fact(dn, "settled.task:lex_clf_1.attempts"), 1)

        settlement_data["status"] = "failed"
        retrieved["status"] = "hacked"
        self.assertEqual(self.adapter.get_node_state(dn, "task:lex_clf_1"), "done")

    def test_set_domain_document_replaces_and_guards_terminal(self) -> None:
        dn = "setdoc.com"
        self.adapter.enlist_domain(dn, "api", {}, "now", "v1")
        self.adapter.set_fact(dn, "dns.a", 1)

        doc = self.adapter.get_domain_document(dn)
        doc["dns"]["b"] = 2
        doc["origin"] = "feed"
        self.adapter.set_domain_document(dn, doc)
        self.assertEqual(self.adapter.get_fact(dn, "dns.b"), 2)
        self.assertEqual(self.adapter.get_fact(dn, "origin"), "feed")

        self.adapter.settle_domain(dn, state="halted", verdict="malicious")
        doc = self.adapter.get_domain_document(dn)
        doc["state"] = "exhausted"
        with self.assertRaises(FactOverwriteError):
            self.adapter.set_domain_document(dn, doc)
        self.assertEqual(self.adapter.get_fact(dn, "state"), "halted")

        doc["state"] = "halted"
        self.adapter.set_domain_document(dn, doc)
        self.assertEqual(self.adapter.get_fact(dn, "state"), "halted")

        with self.assertRaises(DomainNotEnlistedError):
            self.adapter.set_domain_document("missing.com", {"dn": "missing.com"})

    def test_terminal_state_and_verdict(self) -> None:
        dn = "verdict-test.com"
        self.adapter.enlist_domain(dn, "feed", {}, "now", "h4x1")

        self.adapter.settle_domain(
            dn,
            state="halted",
            verdict="malicious",
            verdict_threat="phishing",
            verdict_at="2026-08-19T09:30:03Z",
            verdict_gate="gate:lex",
            verdict_case="malicious",
            verdict_flow_version="h4x1",
        )

        self.assertEqual(self.adapter.get_fact(dn, "state"), "halted")
        self.assertEqual(self.adapter.get_fact(dn, "verdict"), "malicious")
        self.assertEqual(self.adapter.get_fact(dn, "verdict_threat"), "phishing")
        self.assertEqual(self.adapter.get_fact(dn, "verdict_at"), "2026-08-19T09:30:03Z")
        self.assertEqual(self.adapter.get_fact(dn, "verdict_gate"), "gate:lex")
        self.assertEqual(self.adapter.get_fact(dn, "verdict_case"), "malicious")
        self.assertEqual(self.adapter.get_fact(dn, "verdict_flow_version"), "h4x1")

    def test_get_expired_domains_ttl_boundary(self) -> None:
        dn = "ttl.com"
        self.adapter.enlist_domain(dn, "feed", {}, "now", "v1")
        self.adapter.settle_domain(dn, state="exhausted", settled_at=1000.0)

        self.assertEqual(self.adapter.get_expired_domains(1060.0, 60.0), [])
        self.assertEqual(self.adapter.get_expired_domains(1060.5, 60.0), [dn])

        self.adapter.enlist_domain("never-settled.com", "feed", {}, "now", "v1")
        self.assertEqual(self.adapter.get_expired_domains(10000.0, 60.0), [dn])

    def test_terminal_document_update_is_indexed_for_eviction(self) -> None:
        dn = "terminal-via-update.com"
        self.adapter.enlist_domain(dn, "feed", {}, "now", "v1")

        self.adapter.apply_document_update(dn, lambda doc: doc.update(state="exhausted"))
        self.adapter.apply_document_update(dn, lambda doc: doc.update(verdict_threat=None))

        self.assertEqual(self.adapter.get_expired_domains(time.time() + 61, 60.0), [dn])

    def test_documents_are_stored_as_portable_json(self) -> None:
        dn = "encoding.example"
        self.adapter.enlist_domain(dn, "feed", {"label": "č\ud800"}, "now", "v1")

        self.assertEqual(self.adapter.get_fact(dn, "args.label"), "č\ud800")
        with self.assertRaises(ValueError):
            self.adapter.set_fact(dn, "score", float("inf"))

    def test_store_key_matches_document_key(self) -> None:
        self.adapter.enlist_domain(" Mixed.Example.COM ", "feed", {}, "now", "v1")

        key = self.adapter.store_key(" Mixed.Example.COM ")

        self.assertEqual(key, "thor:domain:mixed.example.com")
        self.assertTrue(redis.Redis.from_url(TEST_URL).exists(key))

    def test_evict_domain_terminal_cleanup_and_reenlist(self) -> None:
        dn = "evict-me.com"
        self.adapter.enlist_domain(dn, "feed", {}, "now", "v1")
        self.adapter.set_fact(dn, "dns.a", 1)
        self.adapter.settle_domain(dn, state="halted", verdict="malicious", settled_at=1000.0)

        self.adapter.evict_domain(dn)

        with self.assertRaises(DomainNotEnlistedError):
            self.adapter.get_domain_document(dn)
        self.assertEqual(self.adapter.get_expired_domains(10000.0, 60.0), [])
        self.assertEqual(self.metrics.get_value("evictions"), 1)

        self.adapter.enlist_domain(dn, "feed", {}, "now", "v2")
        self.assertEqual(self.adapter.get_fact(dn, "flow_version"), "v2")
        self.assertIsNone(self.adapter.get_fact(dn, "verdict"))
        with self.assertRaises(FactNotFoundError):
            self.adapter.get_fact(dn, "dns.a")
        self.assertEqual(self.adapter.get_expired_domains(10000.0, 60.0), [])

    def test_evict_domain_refused_when_running(self) -> None:
        dn = "still-running.com"
        self.adapter.enlist_domain(dn, "feed", {}, "now", "v1")

        self.adapter.evict_domain(dn)

        self.assertEqual(self.adapter.get_fact(dn, "state"), "running")
        self.assertEqual(self.metrics.get_value("evictions"), 0)

    def test_evict_domain_not_enlisted_is_noop(self) -> None:
        self.adapter.evict_domain("ghost.com")
        self.assertEqual(self.metrics.get_value("evictions"), 0)


class FlakyExpiredDomainsAdapter(DragonflyFactStoreAdapter):
    """Real adapter whose get_expired_domains fails once, then recovers."""

    def __init__(self, metrics: MetricsCollector | None = None) -> None:
        super().__init__(url=TEST_URL, metrics=metrics)
        self.raised = False

    def get_expired_domains(self, current_time: float, ttl: float) -> list[str]:
        if not self.raised:
            self.raised = True
            raise RuntimeError("simulated store failure")
        return super().get_expired_domains(current_time, ttl)


class TestStaleDomainEvictor(unittest.TestCase):
    def setUp(self) -> None:
        self.metrics = MetricsCollector()
        self.adapter = create_test_adapter(metrics=self.metrics)
        self.addCleanup(self.adapter.close)

    def _wait_until_evicted(self, dn: str, timeout: float = 2.0, adapter: FactStoreAdapter | None = None) -> bool:
        adapter = adapter or self.adapter
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                adapter.get_domain_document(dn)
            except DomainNotEnlistedError:
                return True
            time.sleep(0.02)
        return False

    def test_evictor_evicts_expired_and_keeps_the_rest(self) -> None:
        stale_a = "stale-a.com"
        stale_b = "stale-b.com"
        fresh = "fresh.com"
        running = "running.com"
        for dn in (stale_a, stale_b, fresh, running):
            self.adapter.enlist_domain(dn, "feed", {}, "now", "v1")
        self.adapter.settle_domain(stale_a, state="exhausted", settled_at=time.time() - 100.0)
        self.adapter.settle_domain(stale_b, state="halted", verdict="malicious", settled_at=time.time() - 100.0)
        self.adapter.settle_domain(fresh, state="halted", verdict="clean")

        evictor = StaleDomainEvictor(self.adapter, ttl=60.0, check_interval=0.05)
        evictor.start()
        self.addCleanup(evictor.stop)

        self.assertTrue(self._wait_until_evicted(stale_a))
        self.assertTrue(self._wait_until_evicted(stale_b))
        self.assertEqual(self.adapter.get_fact(fresh, "state"), "halted")
        self.assertEqual(self.adapter.get_fact(running, "state"), "running")
        self.assertEqual(self.metrics.get_value("evictions"), 2)

    def test_evictor_stop_halts_loop(self) -> None:
        dn = "after-stop.com"
        self.adapter.enlist_domain(dn, "feed", {}, "now", "v1")

        evictor = StaleDomainEvictor(self.adapter, ttl=60.0, check_interval=0.05)
        evictor.start()
        evictor.stop()
        self.assertFalse(any(t.name == "StaleDomainEvictor" for t in threading.enumerate()))

        self.adapter.settle_domain(dn, state="exhausted", settled_at=time.time() - 100.0)
        time.sleep(0.2)
        self.assertEqual(self.adapter.get_fact(dn, "state"), "exhausted")
        self.assertEqual(self.metrics.get_value("evictions"), 0)

    def test_evictor_start_idempotent_and_restartable(self) -> None:
        evictor = StaleDomainEvictor(self.adapter, ttl=60.0, check_interval=0.05)
        self.addCleanup(evictor.stop)

        def evictor_threads() -> list[threading.Thread]:
            return [t for t in threading.enumerate() if t.name == "StaleDomainEvictor"]

        evictor.start()
        evictor.start()
        self.assertEqual(len(evictor_threads()), 1)

        evictor.stop()
        self.assertEqual(len(evictor_threads()), 0)

        evictor.start()
        self.assertEqual(len(evictor_threads()), 1)

    def test_evictor_survives_adapter_error(self) -> None:
        flush_test_store()
        metrics = MetricsCollector()
        adapter = FlakyExpiredDomainsAdapter(metrics=metrics)
        dn = "flaky.com"
        adapter.enlist_domain(dn, "feed", {}, "now", "v1")
        adapter.settle_domain(dn, state="halted", verdict="malicious", settled_at=time.time() - 100.0)

        evictor = StaleDomainEvictor(adapter, ttl=60.0, check_interval=0.05)
        evictor.start()
        self.addCleanup(evictor.stop)

        self.assertTrue(self._wait_until_evicted(dn, adapter=adapter))
        self.assertEqual(metrics.get_value("evictions"), 1)
