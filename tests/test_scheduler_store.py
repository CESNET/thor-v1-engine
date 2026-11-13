"""The scheduler against the real Dragonfly adapter."""

from __future__ import annotations

import time
import unittest

from engine_support import Records, RecordingOutputs, staged_flow
from store_support import create_test_adapter
from thor_engine.flow import Flow, FlowRegistry
from thor_engine.scheduler import Scheduler


class SchedulerOnDragonflyTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = create_test_adapter()
        self.addCleanup(self.store.close)
        self.outputs = RecordingOutputs()
        self.scheduler = Scheduler(
            FlowRegistry.of([Flow.from_artifact(staged_flow())]), self.store, self.outputs
        )
        self.records = Records()

    def test_domain_runs_to_a_verdict_and_is_indexed_for_eviction(self) -> None:
        verdict = self.records.result("lex", {"lex_score": 0.97})
        for record in (
            self.records.enlist(),
            self.records.result("dns", {"a_records": ["192.0.2.1"]}),
            verdict,
        ):
            self.scheduler.handle(record)
        document = self.store.get_domain_document("example.com")

        self.scheduler.handle(verdict)

        self.assertEqual(document["state"], "halted")
        self.assertEqual(document["dns"], {"a_records": ["192.0.2.1"]})
        self.assertEqual(self.store.get_domain_document("example.com"), document)
        self.assertEqual(len(self.outputs.finishes), 2)
        self.assertEqual(self.store.get_expired_domains(time.time() + 61, 60.0), ["example.com"])


if __name__ == "__main__":
    unittest.main()
