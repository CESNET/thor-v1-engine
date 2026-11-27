from __future__ import annotations

import copy
import json
import math
import os
import tempfile
import unittest
from pathlib import Path
from typing import Any

from thor_engine.flow import Flow, FlowDirectory, FlowError, FlowRegistry

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


def task(service: str, *, wait: list[str], produces: list[str], scope: str | None = None) -> dict:
    return {
        "id": f"task:{service}",
        "kind": "task",
        "service": service,
        "scatter_context": None,
        "wait_for_facts": wait,
        "wait_for_settled": [],
        "scope": scope,
        "produces": produces,
    }


def gate(name: str, *, after: list[str]) -> dict:
    return {
        "id": f"gate:{name}",
        "kind": "gate",
        "wait_for_facts": [],
        "wait_for_settled": after,
        "scope": None,
        "produces": [f"gate-pass:{name}"],
        "case": None,
        "condition": {"op": "all", "operands": []},
        "on_pass": f"gate-pass:{name}",
        "on_halt": "halted",
    }


def artifact(version: str = "v1", collector: str = "dns") -> dict:
    return {
        "schema_version": 1,
        "version": version,
        "nodes": [
            task(collector, wait=["dn"], produces=["a_records"], scope="dns"),
            task("dns_clf", wait=["dns"], produces=["dns_score"]),
            gate("network", after=[f"task:{collector}", "task:dns_clf"]),
            task("report", wait=["dns_score", "gate-pass:network"], produces=["summary"]),
        ],
        "triggers": {},
    }


class FlowTests(unittest.TestCase):
    def test_loads_the_local_example(self) -> None:
        flow = Flow.load(EXAMPLES / "local-dev" / "flow.json")

        self.assertEqual(flow.services, {"lex_clf_1", "lex_clf_2"})
        self.assertEqual(flow.nodes["gate:lex-way-too-sus"].on_halt, "halted")

    def test_scatter_flows_are_refused_until_the_contract_covers_them(self) -> None:
        with self.assertRaisesRegex(FlowError, "scatter"):
            Flow.load(EXAMPLES / "v2-flatdiesel" / "flow.json")

    def test_writes_wake_waiters_on_the_same_path_its_parents_and_children(self) -> None:
        flow = Flow.from_artifact(artifact())

        woken = flow.awakened_by(paths=["dns.a_records"])
        settled = flow.awakened_by(settled=["task:dns_clf"])

        self.assertEqual([node.id for node in woken], ["task:dns_clf"])
        self.assertEqual([node.id for node in settled], ["gate:network"])

    def test_producers_include_scoped_writers_and_gates(self) -> None:
        flow = Flow.from_artifact(artifact())

        self.assertEqual(flow.producers_of("dns"), {"task:dns"})
        self.assertEqual(flow.producers_of("gate-pass:network"), {"gate:network"})
        self.assertEqual(flow.producers_of("dn"), frozenset())
        self.assertEqual([n.id for n in flow.consumers_of("task:dns_clf")], ["task:report"])

    def test_rejects_unsupported_artifact_schema(self) -> None:
        with self.assertRaisesRegex(FlowError, "schema_version"):
            Flow.from_artifact({**artifact(), "schema_version": 2})

    def test_rejects_settlement_on_unknown_nodes(self) -> None:
        broken = copy.deepcopy(artifact())
        broken["nodes"][2]["wait_for_settled"].append("task:ghost")

        with self.assertRaisesRegex(FlowError, "task:ghost"):
            Flow.from_artifact(broken)

    def test_rejects_accepted_args_that_do_not_describe_the_args(self) -> None:
        cases = {
            "unknown argument types": {"timeout": "duration"},
            "args missing from accepted_args": {},
        }
        for message, accepted in cases.items():
            broken = copy.deepcopy(artifact())
            broken["nodes"][0].update(args={"timeout": 5}, accepted_args=accepted)
            with self.subTest(message), self.assertRaisesRegex(FlowError, message):
                Flow.from_artifact(broken)

    def test_rejects_a_timeout_that_is_not_a_positive_number(self) -> None:
        for timeout in (0, -5, "30s", True, math.inf, math.nan, 1e15):
            broken = copy.deepcopy(artifact())
            broken["nodes"][0]["timeout_ms"] = timeout
            with self.subTest(timeout=timeout), self.assertRaisesRegex(FlowError, "timeout_ms"):
                Flow.from_artifact(broken)

    def test_rejects_malformed_nodes_and_conditions(self) -> None:
        missing_field = copy.deepcopy(artifact())
        del missing_field["nodes"][0]["produces"]
        bad_condition = copy.deepcopy(artifact())
        bad_condition["nodes"][2]["condition"] = {"op": "xor"}

        cases: list[Any] = [missing_field, bad_condition, [], "flow"]
        for broken in cases:
            with self.subTest(broken=broken), self.assertRaises(FlowError):
                Flow.from_artifact(broken)


class FlowRegistryTests(unittest.TestCase):
    def test_new_deploy_becomes_current_and_old_versions_stay_loaded(self) -> None:
        old, new = Flow.from_artifact(artifact("v1")), Flow.from_artifact(artifact("v2"))
        registry = FlowRegistry.of([old])

        registry.deploy(new)

        self.assertIs(registry.current, new)
        self.assertIs(registry.get("v1"), old)
        self.assertIsNone(registry.get("v0"))
        self.assertEqual(registry.versions(), ["v1", "v2"])

    def test_refuses_flows_with_services_outside_the_subscription(self) -> None:
        registry = FlowRegistry.of([Flow.from_artifact(artifact("v1"))])

        with self.assertRaisesRegex(FlowError, "whois"):
            registry.deploy(Flow.from_artifact(artifact("v2", collector="whois")))

        self.assertEqual(registry.current.version, "v1")

    def test_same_version_with_different_content_is_refused(self) -> None:
        registry = FlowRegistry.of([Flow.from_artifact(artifact("v1"))])
        changed = copy.deepcopy(artifact("v1"))
        changed["nodes"][0]["produces"].append("cname")

        with self.assertRaisesRegex(FlowError, "different content"):
            registry.deploy(Flow.from_artifact(changed))


class FlowDirectoryTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.path = Path(temporary.name)
        self.now = 0.0

    def write(self, name: str, content: dict | str) -> None:
        text = content if isinstance(content, str) else json.dumps(content)
        (self.path / name).write_text(text)

    def open(self) -> FlowDirectory:
        return FlowDirectory(self.path, refresh_seconds=10, clock=lambda: self.now)

    def test_a_single_artifact_is_current(self) -> None:
        self.write("v1.json", artifact("v1"))

        flows = self.open()

        self.assertEqual(flows.current.version, "v1")
        self.assertEqual(flows.services, {"dns", "dns_clf", "report"})

    def test_several_artifacts_need_current_json(self) -> None:
        self.write("v1.json", artifact("v1"))
        self.write("v2.json", artifact("v2"))

        with self.assertRaisesRegex(FlowError, "current.json"):
            self.open()

        os.symlink(self.path / "v1.json", self.path / "current.json")
        self.assertEqual(self.open().current.version, "v1")

    def test_deploy_is_picked_up_on_the_next_refresh(self) -> None:
        self.write("v1.json", artifact("v1"))
        flows = self.open()

        self.write("v2.json", artifact("v2"))
        self.write("current.json", artifact("v2"))
        self.assertEqual(flows.current.version, "v1")

        self.now = 10.0
        self.assertEqual(flows.current.version, "v2")
        self.assertIsNotNone(flows.get("v1"))

    def test_unknown_version_triggers_an_immediate_reload(self) -> None:
        self.write("v1.json", artifact("v1"))
        flows = self.open()
        self.write("v2.json", artifact("v2"))

        flow = flows.get("v2")
        assert flow is not None
        self.assertEqual(flow.version, "v2")
        self.assertIsNone(flows.get("v3"))
        self.assertEqual(flows.current.version, "v1")

    def test_bad_artifacts_at_runtime_are_skipped(self) -> None:
        self.write("v1.json", artifact("v1"))
        flows = self.open()
        changed = copy.deepcopy(artifact("v1"))
        changed["nodes"][0]["produces"].append("cname")
        self.write("broken.json", "{")
        self.write("conflict.json", changed)
        self.write("current.json", artifact("v2", collector="whois"))
        self.now = 10.0

        with self.assertLogs("thor_engine.flow", "ERROR") as logs:
            self.assertEqual(flows.current.version, "v1")

        self.assertEqual(len(logs.output), 3)
        self.assertIsNone(flows.get("v2"))

    def test_startup_fails_fast_on_a_bad_artifact(self) -> None:
        self.write("v1.json", artifact("v1"))
        self.write("broken.json", "{")

        with self.assertRaisesRegex(FlowError, "broken.json"):
            self.open()


if __name__ == "__main__":
    unittest.main()
