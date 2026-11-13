import logging
import time
import unittest

from store_support import create_test_adapter

from thor_engine.store.evictor import StaleDomainEvictor
from thor_engine.store.exceptions import (
    DomainNotEnlistedError,
    FactNotFoundError,
    FactOverwriteError,
    ReenlistError,
)
from thor_engine.store.metrics import MetricsCollector

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")


class TestFactStoreIntegration(unittest.TestCase):
    def setUp(self) -> None:
        self.metrics = MetricsCollector()
        self.adapter = create_test_adapter(metrics=self.metrics)
        self.addCleanup(self.adapter.close)

    def _wait_until_evicted(self, dn: str, timeout: float = 2.0) -> bool:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                self.adapter.get_domain_document(dn)
            except DomainNotEnlistedError:
                return True
            time.sleep(0.02)
        return False

    def test_scenario_early_halt_reconstructs_spec_example_document(self) -> None:
        dn = "example.com"

        self.adapter.enlist_domain(dn, "feed:alexa", {"mx": True}, "2026-08-19T09:30:00Z", "h4x1")

        with self.assertRaises(ReenlistError):
            self.adapter.enlist_domain(dn, "feed:other", {}, "2026-08-19T09:31:00Z", "v2")
        self.assertEqual(self.adapter.get_fact(dn, "origin"), "feed:alexa")
        self.assertEqual(self.adapter.get_fact(dn, "state"), "running")

        self.adapter.apply_result(
            dn,
            "dns",
            {
                "cname": {"value": "edge.example.net"},
                "ip_addresses": [
                    {"ip": "192.168.1.1", "rtt": {"min": 300, "avg": 450, "max": 600}},
                    {"ip": "192.168.1.2", "rtt": {"min": 310, "avg": 460, "max": 610}},
                ],
            },
        )
        self.adapter.apply_result(
            dn,
            "rdap",
            {
                "registrar": "Example Registrar LLC",
                "created_at": "2010-05-04T00:00:00Z",
                "registrant": {"name": "John Doe", "email": "john@example.net"},
            },
        )
        self.adapter.apply_result(
            dn,
            "whois",
            {
                "registrar": "Example Registrar LLC",
                "nameservers": ["ns1.example.net", "ns2.example.net"],
            },
        )
        self.adapter.apply_result(
            dn,
            "tls",
            {
                "issuer": "Let's Encrypt",
                "valid_from": "2026-06-01T00:00:00Z",
                "valid_to": "2026-08-30T00:00:00Z",
            },
        )

        self.adapter.apply_result(dn, None, {"lex_clf_1": {"score": 0.92, "label": "malicious"}})

        self.adapter.set_node_settlement(
            dn, "task:lex_clf_1", {"status": "done", "at": "2026-08-19T09:30:01Z", "attempts": 1}
        )
        self.adapter.set_node_settlement(
            dn, "task:lex_clf_2", {"status": "failed", "at": "2026-08-19T09:30:02Z", "attempts": 1}
        )

        self.adapter.set_fact(dn, "gate-pass:lex", True)
        self.adapter.set_node_settlement(
            dn, "gate:lex", {"status": "done", "at": "2026-08-19T09:30:03Z", "attempts": 1}
        )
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

        expected = {
            "dn": "example.com",
            "origin": "feed:alexa",
            "args": {"mx": True},
            "enlisted_at": "2026-08-19T09:30:00Z",
            "flow_version": "h4x1",
            "settled": {
                "task:lex_clf_1": {"status": "done", "at": "2026-08-19T09:30:01Z", "attempts": 1},
                "task:lex_clf_2": {"status": "failed", "at": "2026-08-19T09:30:02Z", "attempts": 1},
                "gate:lex": {"status": "done", "at": "2026-08-19T09:30:03Z", "attempts": 1},
            },
            "state": "halted",
            "verdict": "malicious",
            "verdict_threat": "phishing",
            "verdict_at": "2026-08-19T09:30:03Z",
            "verdict_gate": "gate:lex",
            "verdict_case": "malicious",
            "verdict_flow_version": "h4x1",
            "gate-pass:lex": True,
            "dns": {
                "cname": {"value": "edge.example.net"},
                "ip_addresses": [
                    {"ip": "192.168.1.1", "rtt": {"min": 300, "avg": 450, "max": 600}},
                    {"ip": "192.168.1.2", "rtt": {"min": 310, "avg": 460, "max": 610}},
                ],
            },
            "rdap": {
                "registrar": "Example Registrar LLC",
                "created_at": "2010-05-04T00:00:00Z",
                "registrant": {"name": "John Doe", "email": "john@example.net"},
            },
            "whois": {
                "registrar": "Example Registrar LLC",
                "nameservers": ["ns1.example.net", "ns2.example.net"],
            },
            "tls": {
                "issuer": "Let's Encrypt",
                "valid_from": "2026-06-01T00:00:00Z",
                "valid_to": "2026-08-30T00:00:00Z",
            },
            "lex_clf_1": {"score": 0.92, "label": "malicious"},
        }

        self.assertEqual(self.adapter.get_domain_document(dn), expected)
        self.assertEqual(self.metrics.get_value("settlements"), 1)
        self.assertEqual(self.metrics.get_value("fact_overwrite_errors"), 0)

    def test_scenario_exhausted_without_verdict(self) -> None:
        dn = "quiet.com"
        self.adapter.enlist_domain(dn, "feed:alexa", {}, "2026-08-19T09:30:00Z", "h4x1")
        self.adapter.apply_result(dn, "dns", {"cname": {"value": "edge.quiet.net"}})
        self.adapter.set_node_state(dn, "task:dns_1", "done", at="2026-08-19T09:30:01Z", attempts=1)

        self.adapter.settle_domain(dn, state="exhausted")

        self.assertEqual(self.adapter.get_fact(dn, "state"), "exhausted")
        self.assertIsNone(self.adapter.get_fact(dn, "verdict"))
        self.assertIsNone(self.adapter.get_fact(dn, "verdict_threat"))
        self.assertIsNone(self.adapter.get_fact(dn, "verdict_gate"))
        self.assertIsNone(self.adapter.get_fact(dn, "verdict_case"))
        self.assertRegex(self.adapter.get_fact(dn, "verdict_at"), r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")
        self.assertEqual(self.adapter.get_fact(dn, "verdict_flow_version"), "h4x1")

        with self.assertRaises(FactOverwriteError):
            self.adapter.settle_domain(dn, state="halted", verdict="malicious")
        self.assertEqual(self.adapter.get_fact(dn, "state"), "exhausted")

    def test_scenario_duplicate_result_dropped_and_logged(self) -> None:
        dn = "dup.com"
        self.adapter.enlist_domain(dn, "api", {}, "t", "v1")
        result = {"cname": {"value": "edge.dup.net"}, "ip_addresses": [{"ip": "10.0.0.1"}]}
        self.adapter.apply_result(dn, "dns", result)

        with self.assertLogs("thor_store.adapter", level="WARNING") as captured:
            self.adapter.apply_result(dn, "dns", result)
        self.assertEqual(len(captured.records), 2)
        self.assertTrue(any("Duplicate fact dropped" in line for line in captured.output))

        self.assertEqual(self.adapter.get_fact(dn, "dns.cname.value"), "edge.dup.net")
        self.assertEqual(self.metrics.get_value("fact_overwrite_errors"), 2)
        self.assertEqual(self.metrics.get_value("fact_writes"), 2)

        self.adapter.apply_result(
            dn,
            "dns",
            {
                "cname": {"value": "evil.net"},
                "aaaa": [{"ip": "10.0.0.2"}],
            },
        )
        self.assertEqual(self.adapter.get_fact(dn, "dns.cname.value"), "edge.dup.net")
        self.assertEqual(self.adapter.get_fact(dn, "dns.aaaa.0.ip"), "10.0.0.2")
        self.assertEqual(self.metrics.get_value("fact_writes"), 3)
        self.assertEqual(self.metrics.get_value("fact_overwrite_errors"), 3)

    def test_scenario_scatter_instances_and_per_element_facts(self) -> None:
        dn = "scatter.com"
        self.adapter.enlist_domain(dn, "feed", {}, "t", "v1")
        self.adapter.apply_result(
            dn,
            "dns",
            {
                "ip_addresses": [
                    {"ip": "192.168.1.1"},
                    {"ip": "192.168.1.2"},
                    {"ip": "192.168.1.3"},
                ]
            },
        )
        scatter_id = "scatter:ping"

        self.adapter.set_scatter_instance_state(dn, scatter_id, 0, "dispatched")
        self.adapter.set_scatter_instance_state(dn, scatter_id, 1, "dispatched")
        self.adapter.set_scatter_instance_state(dn, scatter_id, 2, "skipped")

        self.assertFalse(self.adapter.is_scatter_settled(dn, scatter_id, 3))
        self.assertTrue(self.adapter.is_scatter_settled(dn, scatter_id, 0))

        self.adapter.apply_result(dn, "dns.ip_addresses.0", {"rtt": {"min": 300, "avg": 450, "max": 600}})
        self.adapter.apply_result(dn, "dns.ip_addresses.1", {"rtt": {"min": 310, "avg": 460, "max": 610}})
        self.adapter.set_scatter_instance_state(dn, scatter_id, 0, "done", attempts=1)
        self.adapter.set_scatter_instance_state(dn, scatter_id, 1, "failed", attempts=2)

        self.assertTrue(self.adapter.is_scatter_settled(dn, scatter_id, 3))
        self.assertEqual(self.adapter.get_fact(dn, f"settled.node_state:{scatter_id}:1.attempts"), 2)

        self.assertEqual(self.adapter.get_fact(dn, "dns.ip_addresses.1.rtt.avg"), 460)

        with self.assertRaises(FactNotFoundError):
            self.adapter.get_fact(dn, "dns.ip_addresses.2.rtt")

    def test_scenario_full_lifecycle_until_eviction(self) -> None:
        dn = "phish.example.net"
        self.adapter.enlist_domain(dn, "feed:alexa", {}, "2026-08-19T09:30:00Z", "h4x1")
        self.adapter.apply_result(dn, "rdap", {"registrar": "Example Registrar LLC"})
        self.adapter.settle_domain(
            dn,
            state="halted",
            verdict="malicious",
            verdict_threat="phishing",
            verdict_gate="gate:lex",
            verdict_case="malicious",
            settled_at=time.time() - 120.0,
        )

        evictor = StaleDomainEvictor(self.adapter, ttl=60.0, check_interval=0.05)
        evictor.start()
        self.addCleanup(evictor.stop)

        self.assertTrue(self._wait_until_evicted(dn))

        with self.assertRaises(DomainNotEnlistedError):
            self.adapter.get_fact(dn, "rdap.registrar")
        self.assertEqual(self.metrics.get_value("evictions"), 1)

        self.adapter.enlist_domain(dn, "feed:alexa", {}, "2026-08-19T10:00:00Z", "h4x2")
        self.assertEqual(self.adapter.get_fact(dn, "flow_version"), "h4x2")
        self.assertEqual(self.adapter.get_fact(dn, "state"), "running")
        self.assertIsNone(self.adapter.get_fact(dn, "verdict"))
        with self.assertRaises(FactNotFoundError):
            self.adapter.get_fact(dn, "rdap.registrar")
        self.assertEqual(self.adapter.get_expired_domains(time.time(), 60.0), [])
        self.assertEqual(self.metrics.get_value("enlistments"), 2)
