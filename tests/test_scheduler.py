from __future__ import annotations

import copy
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from engine_support import MemoryStore, RecordingOutputs, Records, artifact, compile_local_demo, gate, staged_flow, task

from thor_engine.flow import Flow, FlowRegistry
from thor_engine.kafka_transport import KafkaRecord, PoisonRecordError
from thor_engine.scheduler import Scheduler, UnknownFlowVersion

NOW = "2026-08-19T09:30:05Z"


class SchedulerTestCase(unittest.TestCase):
    flow_artifact = staticmethod(staged_flow)

    def setUp(self) -> None:
        self.flows = FlowRegistry.of([Flow.from_artifact(self.flow_artifact())])
        self.store = MemoryStore()
        self.outputs = RecordingOutputs()
        self.scheduler = Scheduler(self.flows, self.store, self.outputs, clock=lambda: NOW)
        self.records = Records()

    def handle(self, *records: KafkaRecord) -> None:
        for record in records:
            self.scheduler.handle(record)

    @property
    def doc(self) -> dict:
        return self.store.document("example.com")


class CompiledLocalDemoTests(unittest.TestCase):
    def test_compiled_demo_waits_for_both_scores_and_finishes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            flow = Flow.load(compile_local_demo(Path(directory)))

        for first_score, state, verdict in ((0.95, "halted", "halted"), (0.25, "exhausted", None)):
            with self.subTest(first_score=first_score):
                store, outputs, records = MemoryStore(), RecordingOutputs(), Records()
                scheduler = Scheduler(FlowRegistry.of([flow]), store, outputs, clock=lambda: NOW)

                scheduler.handle(records.enlist())
                self.assertCountEqual(outputs.dispatched_nodes(), ["task:lex_clf_1", "task:lex_clf_2"])

                scheduler.handle(records.result("lex_clf_1", {"lex_score_1": first_score}))
                self.assertFalse(outputs.finishes)
                self.assertNotIn("gate:lex-way-too-sus", store.document(records.domain)["settled"])

                scheduler.handle(records.result("lex_clf_2", {"lex_score_2": 0.25}))
                self.assertEqual(store.document(records.domain)["state"], state)
                self.assertEqual(len(outputs.finishes), 1)
                finish = outputs.finishes[0]
                self.assertEqual(finish.type, "domain.finish")
                self.assertEqual(finish.data["state"], state)
                self.assertEqual(finish.data["verdict"], verdict)


class EnlistTests(SchedulerTestCase):
    def test_enlist_pins_the_flow_and_dispatches_ready_tasks(self) -> None:
        self.handle(self.records.enlist(args={"timeout": 9, "unrelated": True}))

        self.assertEqual(self.outputs.dispatched_nodes(), ["task:dns", "task:lex"])
        dispatch = self.outputs.dispatches[0]
        self.assertEqual(dispatch.domain, "Example.com")
        self.assertEqual(dispatch.correlation_id, "corr-1")
        self.assertEqual(dispatch.occurred_at, NOW)
        self.assertEqual(
            dict(dispatch.data),
            {
                "node_id": "task:dns",
                "index_path": [],
                "service": "dns",
                "flow_version": "v1",
                "args": {"timeout": 9},
                "facts": {"dn": "example.com"},
            },
        )
        self.assertEqual(self.doc["settled"]["task:dns"]["status"], "running")
        self.assertEqual(self.outputs.tracked, [("Example.com", "v1")])

    def test_domain_args_are_checked_against_the_declared_args(self) -> None:
        dns = task("dns", wait=["dn"], produces=["a"], args={"timeout": 5})
        self.flows.deploy(
            Flow.from_artifact(artifact("typed", [{**dns, "accepted_args": {"timeout": "number", "mx": "boolean"}}]))
        )

        with self.assertLogs("thor_engine.scheduler", "WARNING") as logs:
            self.handle(self.records.enlist(args={"timeout": "9", "mx": True, "unrelated": 1}))

        self.assertEqual(self.outputs.dispatches[0].data["args"], {"timeout": 5, "mx": True})
        self.assertIn("task:dns ignored: timeout", logs.output[0])

    def test_dispatch_records_the_deadline_of_its_timeout(self) -> None:
        self.flows.deploy(
            Flow.from_artifact(artifact("timed", [task("dns", wait=["dn"], produces=["a"], timeout_ms=1500)]))
        )

        self.handle(self.records.enlist())

        self.assertEqual(self.doc["settled"]["task:dns"]["deadline"], "2026-08-19T09:30:06.500Z")

    def test_repeated_enlist_is_ignored(self) -> None:
        self.handle(self.records.enlist(), self.records.enlist())

        self.assertEqual(self.outputs.dispatched_nodes(), ["task:dns", "task:lex"])

    def test_enlist_interrupted_after_the_document_was_created_is_completed(self) -> None:
        record = self.records.enlist()
        self.store.enlist_domain("Example.com", "feed:test", {}, "2026-08-19T09:30:00Z", "v1")

        self.handle(record)

        self.assertEqual(self.outputs.dispatched_nodes(), ["task:dns", "task:lex"])

    def test_flow_without_runnable_nodes_exhausts_at_enlist(self) -> None:
        self.flows.deploy(Flow.from_artifact(artifact("empty", [task("lex", wait=["never"], produces=["y"])])))

        self.handle(self.records.enlist())

        self.assertEqual(self.doc["state"], "exhausted")
        self.assertEqual(self.doc["settled"]["task:lex"]["status"], "skipped")
        self.assertEqual(len(self.outputs.finishes), 1)


class ResultTests(SchedulerTestCase):
    def test_scoped_facts_are_written_under_the_scope(self) -> None:
        self.handle(self.records.enlist(), self.records.result("dns", {"a_records": ["192.0.2.1"]}))

        self.assertEqual(self.doc["dns"], {"a_records": ["192.0.2.1"]})
        self.assertEqual(self.doc["settled"]["task:dns"], {"status": "done", "at": NOW, "attempts": 1})

    def test_passing_gate_releases_the_next_step(self) -> None:
        self.handle(
            self.records.enlist(),
            self.records.result("dns", {"a_records": []}),
            self.records.result("lex", {"lex_score": 0.2}),
        )

        self.assertTrue(self.doc["gate-pass:lex"])
        self.assertEqual(self.outputs.dispatched_nodes()[-1], "task:report")
        report = self.outputs.dispatches[-1]
        self.assertEqual(report.data["facts"], {"dns": {"a_records": []}, "gate-pass:lex": True})

    def test_halting_gate_finishes_the_domain_with_its_verdict(self) -> None:
        self.handle(
            self.records.enlist(),
            self.records.result("dns", {"a_records": []}),
            self.records.result("lex", {"lex_score": 0.95}),
        )

        self.assertEqual(self.doc["state"], "halted")
        self.assertEqual(self.doc["verdict"], "malicious")
        self.assertEqual(self.doc["verdict_gate"], "gate:lex")
        self.assertNotIn("task:report", self.doc["settled"])
        [finish] = self.outputs.finishes
        self.assertEqual(finish.data["state"], "halted")
        self.assertEqual(finish.data["store_key"], "thor:domain:example.com")
        self.assertEqual(finish.data["flow_version"], "v1")

    def test_failure_skips_dependents_and_the_domain_exhausts(self) -> None:
        self.handle(
            self.records.enlist(),
            self.records.result("dns", outcome="error"),
            self.records.result("lex", {"lex_score": 0.2}),
        )

        self.assertEqual(self.doc["settled"]["task:dns"]["status"], "failed")
        self.assertEqual(self.doc["settled"]["task:dns"]["reason"], "boom")
        self.assertEqual(self.doc["settled"]["task:report"]["status"], "skipped")
        self.assertEqual(self.doc["state"], "exhausted")
        self.assertIsNone(self.doc["verdict"])
        self.assertEqual(self.outputs.finishes[0].data["state"], "exhausted")

    def test_results_after_the_verdict_are_dropped_as_late(self) -> None:
        self.flows.deploy(
            Flow.from_artifact(
                artifact(
                    "eager",
                    [
                        task("lex", wait=["dn"], produces=["lex_score"]),
                        task("dns", wait=["dn"], produces=["a_records"]),
                        gate("lex", after=["task:lex"], condition={"op": "eval", "key": "lex_score", "gt": 0.9}),
                    ],
                )
            )
        )
        self.handle(self.records.enlist(), self.records.result("lex", {"lex_score": 1.0}))
        writes = self.store.writes

        self.handle(self.records.result("dns", {"a_records": []}))

        self.assertEqual(self.store.writes, writes)
        self.assertEqual(len(self.outputs.late), 1)
        self.assertEqual(len(self.outputs.finishes), 1)

    def test_oversized_dispatch_fails_the_task_instead_of_sending_it(self) -> None:
        self.scheduler = Scheduler(self.flows, self.store, self.outputs, clock=lambda: NOW, max_dispatch_bytes=200)
        self.handle(
            self.records.enlist(),
            self.records.result("dns", {"a_records": ["192.0.2.1"] * 50}),
            self.records.result("lex", {"lex_score": 0.2}),
        )

        self.assertNotIn("task:report", self.outputs.dispatched_nodes())
        self.assertEqual(self.doc["settled"]["task:report"]["status"], "failed")
        self.assertEqual(self.doc["state"], "exhausted")

    def test_undeclared_facts_are_refused(self) -> None:
        self.handle(
            self.records.enlist(),
            self.records.result("lex", {"lex_score": 0.2, "gate-pass:lex": True}),
        )

        self.assertNotIn("gate-pass:lex", self.doc)

    def test_results_for_undispatched_or_settled_nodes_are_dropped(self) -> None:
        self.handle(self.records.enlist(), self.records.result("report", {"summary": "forged"}))
        self.handle(self.records.result("dns", {"a_records": [1]}), self.records.result("dns", {"a_records": [2]}))

        self.assertNotIn("summary", self.doc)
        self.assertEqual(self.doc["dns"]["a_records"], [1])

    def test_result_from_another_run_is_dropped(self) -> None:
        self.handle(self.records.enlist(), Records(correlation_id="old-run").result("dns", {"a_records": [1]}))

        self.assertNotIn("dns", self.doc)
        self.assertEqual(self.doc["settled"]["task:dns"]["status"], "running")

    def test_result_must_match_the_dispatched_instance(self) -> None:
        self.handle(self.records.enlist())

        for identity in ({"index_path": [0]}, {"flow_version": "v2"}):
            with self.subTest(**identity):
                self.handle(self.records.result("dns", {"a_records": [1]}, **identity))
                self.assertNotIn("dns", self.doc)

        self.handle(self.records.result("dns", {"a_records": [1]}, index_path=[], flow_version="v1"))
        self.assertEqual(self.doc["dns"], {"a_records": [1]})

    def test_result_for_an_unknown_domain_is_dropped(self) -> None:
        self.handle(self.records.result("dns", {"a_records": []}))

        self.assertEqual(self.store.documents, {})
        self.assertEqual(self.outputs.dispatches, [])

    def test_result_for_a_domain_pinned_to_a_missing_flow_stops_processing(self) -> None:
        self.handle(self.records.enlist())
        document = self.store.document("example.com")
        other = Scheduler(FlowRegistry.of([Flow.from_artifact(staged_flow("v2"))]), self.store, self.outputs)

        with self.assertRaisesRegex(UnknownFlowVersion, "pinned to flow v1"):
            other.handle(self.records.result("dns", {"a_records": []}))

        self.assertEqual(self.store.document("example.com"), document)

    def test_a_record_the_step_cannot_apply_is_poison_and_writes_nothing(self) -> None:
        self.handle(self.records.enlist())
        del self.doc["state"]
        document = copy.deepcopy(self.doc)

        with self.assertRaises(PoisonRecordError) as raised:
            self.handle(self.records.result("dns", {"a_records": []}))

        self.assertIsInstance(raised.exception.__cause__, KeyError)
        self.assertEqual(self.doc, document)

    def test_a_failure_after_the_write_is_not_poison(self) -> None:
        with (
            patch.object(self.outputs, "publish_dispatch", side_effect=ValueError("bug")),
            self.assertRaisesRegex(ValueError, "bug"),
        ):
            self.handle(self.records.enlist())

        self.assertEqual(self.doc["settled"]["task:dns"]["status"], "running")

    def test_finished_domain_keeps_working_after_its_flow_is_retired(self) -> None:
        self.handle(
            self.records.enlist(),
            self.records.result("dns", {"a_records": []}),
            self.records.result("lex", {"lex_score": 0.95}),
        )
        other = Scheduler(FlowRegistry.of([Flow.from_artifact(staged_flow("v2"))]), self.store, self.outputs)

        other.handle(self.records.result("report", {"summary": "late"}))
        other.handle(self.records.enlist())

        self.assertEqual(self.doc["state"], "halted")
        self.assertEqual(len(self.outputs.late), 1)
        self.assertEqual(len(self.outputs.finishes), 1)

    def test_domains_finish_on_the_version_they_were_enlisted_with(self) -> None:
        self.handle(self.records.enlist())
        self.flows.deploy(Flow.from_artifact(staged_flow("v2")))
        self.handle(self.records.result("dns", {"a_records": []}), self.records.result("lex", {"lex_score": 0.1}))

        self.assertEqual(self.outputs.dispatches[-1].data["flow_version"], "v1")


def consecutive_gates_flow(version: str = "v1") -> dict:
    """Two gates in a row, the second one waits for the first to pass."""
    return artifact(
        version,
        [
            task("lex", wait=["dn"], produces=["lex_score"]),
            gate("malicious", after=["task:lex"], condition={"op": "eval", "key": "lex_score", "gte": 0.9}),
            gate(
                "benign",
                after=[],
                wait=["gate-pass:malicious"],
                condition={"op": "eval", "key": "lex_score", "lt": 0.1},
                case="benign",
            ),
            task("expensive", wait=["dn", "gate-pass:benign"], produces=["deep_score"]),
        ],
    )


class ConsecutiveGateTests(SchedulerTestCase):
    flow_artifact = staticmethod(consecutive_gates_flow)

    def test_second_gate_waits_for_the_first_to_pass(self) -> None:
        self.handle(self.records.enlist())

        self.assertEqual(self.outputs.dispatched_nodes(), ["task:lex"])
        self.assertNotIn("gate:benign", self.doc["settled"])
        self.assertEqual(self.doc["state"], "running")

    def test_gates_decide_in_order_once_the_score_arrives(self) -> None:
        self.handle(self.records.enlist(), self.records.result("lex", {"lex_score": 0.5}))

        self.assertTrue(self.doc["gate-pass:benign"])
        self.assertEqual(self.outputs.dispatched_nodes(), ["task:lex", "task:expensive"])


class ReplayTests(SchedulerTestCase):
    def test_replayed_record_resends_its_dispatches_without_writing(self) -> None:
        enlist = self.records.enlist()
        self.handle(enlist)
        writes = self.store.writes

        self.handle(enlist)

        self.assertEqual(self.store.writes, writes)
        self.assertEqual(self.outputs.dispatched_nodes(), ["task:dns", "task:lex"] * 2)
        self.assertEqual(self.outputs.tracked, [("Example.com", "v1")])

    def test_replayed_dispatch_restarts_its_timeout(self) -> None:
        self.flows.deploy(
            Flow.from_artifact(artifact("timed", [task("dns", wait=["dn"], produces=["a"], timeout_ms=1500)]))
        )
        enlist = self.records.enlist()
        self.handle(enlist)

        Scheduler(self.flows, self.store, self.outputs, clock=lambda: "2026-08-19T09:31:00Z").handle(enlist)

        self.assertEqual(self.doc["settled"]["task:dns"]["deadline"], "2026-08-19T09:31:01.500Z")
        self.assertEqual(self.outputs.dispatched_nodes(), ["task:dns"] * 2)

    def test_replayed_record_resends_its_finish(self) -> None:
        verdict = self.records.result("lex", {"lex_score": 0.99})
        self.handle(self.records.enlist(), self.records.result("dns", {"a_records": []}), verdict)

        self.handle(verdict)

        self.assertEqual(len(self.outputs.finishes), 2)
        self.assertEqual(self.outputs.finishes[0], self.outputs.finishes[1])

    def test_replay_does_not_redispatch_into_a_finished_domain(self) -> None:
        enlist = self.records.enlist()
        self.handle(enlist, self.records.result("dns", {"a_records": []}))
        self.handle(self.records.result("lex", {"lex_score": 0.99}))
        dispatched = len(self.outputs.dispatches)

        self.handle(enlist)

        self.assertEqual(len(self.outputs.dispatches), dispatched)


class TimeoutResultTests(SchedulerTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.flows.deploy(
            Flow.from_artifact(artifact("timed", [task("dns", wait=["dn"], produces=["a"], timeout_ms=1500)]))
        )
        self.enlist = self.records.enlist()
        self.handle(self.enlist)

    def timeout(self, deadline: str) -> KafkaRecord:
        return self.records.result("dns", outcome="error", deadline=deadline)

    def at(self, now: str) -> Scheduler:
        return Scheduler(self.flows, self.store, self.outputs, clock=lambda: now)

    def test_a_result_queued_before_its_timeout_counts_even_when_consumed_late(self) -> None:
        late = self.at("2026-08-19T09:40:00Z")

        late.handle(self.records.result("dns", {"a": 1}))
        late.handle(self.timeout("2026-08-19T09:30:06.500Z"))

        self.assertEqual(self.doc["settled"]["task:dns"]["status"], "done")
        self.assertEqual(self.doc["a"], 1)

    def test_a_timeout_for_an_earlier_dispatch_is_ignored(self) -> None:
        self.at("2026-08-19T09:31:00Z").handle(self.enlist)

        self.handle(self.timeout("2026-08-19T09:30:06.500Z"))
        self.assertEqual(self.doc["settled"]["task:dns"]["status"], "running")

        self.handle(self.timeout("2026-08-19T09:31:01.500Z"))
        self.assertEqual(self.doc["settled"]["task:dns"]["status"], "failed")


if __name__ == "__main__":
    unittest.main()
