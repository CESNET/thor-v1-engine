"""Service timeouts against the real store (skipped without Dragonfly)."""

from __future__ import annotations

import time
import unittest
from unittest.mock import Mock

from engine_support import RecordingOutputs, Records, artifact, task
from store_support import create_test_adapter

from thor_engine.flow import Flow, FlowRegistry
from thor_engine.kafka_transport import Envelope, KafkaRecord
from thor_engine.scheduler import Scheduler
from thor_engine.timeouts import CLAIM_LIMIT, TimeoutSweeper


class TimeoutOutputs:
    def __init__(self) -> None:
        self.results: list[Envelope] = []

    def publish_timeout(self, envelope: Envelope) -> None:
        self.results.append(envelope)

    def flush(self) -> None:
        pass


def timed_flow() -> dict:
    return artifact(
        "v1",
        [
            task("dns", wait=["dn"], produces=["a_records"], timeout_ms=5000),
            task("report", wait=["a_records"], produces=["summary"]),
        ],
    )


class TimeoutTests(unittest.TestCase):
    def setUp(self) -> None:
        self.store = create_test_adapter()
        self.addCleanup(self.store.close)
        self.flows = FlowRegistry.of([Flow.from_artifact(timed_flow())])
        # Dispatched in 2026-08, so the deadline is long gone.
        self.scheduler = Scheduler(self.flows, self.store, RecordingOutputs(), clock=lambda: "2026-08-19T09:30:00Z")
        self.records = Records()
        self.enlist = self.records.enlist()
        self.scheduler.handle(self.enlist)

    def sweep(self, sweeper: TimeoutSweeper | None = None) -> list[Envelope]:
        outputs = TimeoutOutputs()
        (sweeper or TimeoutSweeper(self.flows, self.store)).sweep(outputs)
        return outputs.results

    def test_dispatch_without_a_result_is_failed_after_its_timeout(self) -> None:
        [result] = self.sweep()
        self.assertEqual(result.data["error"]["code"], "timeout")
        self.assertEqual(result.data["deadline"], "2026-08-19T09:30:05.000Z")

        self.scheduler.handle(KafkaRecord(envelope=result, topic="thor.result.dns", partition=0, offset=0))

        doc = self.store.get_document("example.com")
        self.assertEqual(doc["settled"]["task:dns"]["reason"], "timeout")
        self.assertEqual(doc["state"], "exhausted")
        self.assertEqual(self.sweep(), [])

    def test_a_claimed_timeout_is_not_sent_twice_within_its_lease(self) -> None:
        self.assertEqual(len(self.sweep()), 1)
        self.assertEqual(self.sweep(), [])

        later = TimeoutSweeper(self.flows, self.store, clock=lambda: time.time() + 120)
        self.assertEqual(len(self.sweep(later)), 1)

    def test_a_result_in_time_cancels_the_timeout(self) -> None:
        self.scheduler.handle(self.records.result("dns", {"a_records": []}))

        self.assertEqual(self.sweep(), [])

    def test_a_replayed_dispatch_is_not_due_until_its_new_deadline(self) -> None:
        Scheduler(self.flows, self.store, RecordingOutputs()).handle(self.enlist)

        self.assertEqual(self.store.claim_expired_deadlines(time.time(), 60), [])

    def test_a_timeout_claimed_before_a_replay_is_ignored(self) -> None:
        [stale] = self.sweep()
        Scheduler(self.flows, self.store, RecordingOutputs()).handle(self.enlist)

        self.scheduler.handle(KafkaRecord(envelope=stale, topic="thor.result.dns", partition=0, offset=0))

        self.assertEqual(self.store.get_document("example.com")["settled"]["task:dns"]["status"], "running")

    def test_a_deadline_moved_after_the_claim_is_not_timed_out(self) -> None:
        Scheduler(self.flows, self.store, RecordingOutputs()).handle(self.enlist)
        store = Mock(wraps=self.store)
        store.claim_expired_deadlines.return_value = [("example.com", "task:dns")]

        self.assertEqual(self.sweep(TimeoutSweeper(self.flows, store)), [])

    def test_a_full_claim_sweeps_again_without_waiting(self) -> None:
        store = Mock(wraps=self.store)
        store.claim_expired_deadlines.side_effect = [[("example.com", "task:dns")] * CLAIM_LIMIT, []]
        sweeper = TimeoutSweeper(self.flows, store)

        self.assertEqual(len(self.sweep(sweeper)), CLAIM_LIMIT)
        self.sweep(sweeper)
        self.assertEqual(store.claim_expired_deadlines.call_count, 2)


if __name__ == "__main__":
    unittest.main()
