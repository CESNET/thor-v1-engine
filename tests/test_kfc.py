"""Compiler contracts exercised independently of Kafka, Redis, and the engine stub."""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from importlib.resources import files
from pathlib import Path

from jsonschema import Draft202012Validator

from thor_kfc import CompileError, compile_flow
from thor_kfc.cli import main

ROOT = Path(__file__).resolve().parents[1]
CATALOG = """
service source {
 requires-facts dn
 provides-facts (collection)items
 timeout 100
 arg (number)limit 10
 arg (bool)optional
 const (number)threshold 0.9
}
service enrich {
 requires-facts .ip
 provides-facts (number)risk
 scope .
 timeout 200
}
service summarize {
 requires-facts items
 provides-facts summary
 timeout 300
}
"""


def by_id(artifact: dict) -> dict:
    return {n["id"]: n for n in artifact["nodes"]}


class CompilerTests(unittest.TestCase):
    def compile(self, flow: str, catalog: str = CATALOG) -> dict:
        return compile_flow(flow, catalog)

    def test_arguments_constants_and_consecutive_gates(self) -> None:
        result = self.compile("""
step "fetch" { run source limit=20; }
gate "risk?" { eval items exists=#true; }
gate "next" { eval dn eq=(const)source.threshold; }
step "summarize" { run summarize; }
""")
        nodes = by_id(result)
        self.assertEqual(nodes["task:source"]["args"], {"limit": 20})
        self.assertEqual(nodes["task:source"]["accepted_args"], {"limit": "number", "optional": "boolean"})
        self.assertEqual(nodes["task:source"]["timeout_ms"], 100)
        self.assertEqual(nodes["gate:next"]["wait_for_facts"], ["gate-pass:risk"])
        self.assertEqual(nodes["gate:next"]["wait_for_settled"], [])
        self.assertEqual(nodes["gate:next"]["condition"]["operands"][0]["eq"], 0.9)
        self.assertEqual(nodes["task:summarize"]["wait_for_facts"], ["items", "gate-pass:next"])

    def test_steps_do_not_create_barriers(self) -> None:
        result = self.compile("step a { run source; }\nstep b { run summarize; }\ngate c { eval summary; }")
        self.assertEqual(by_id(result)["gate:c"]["wait_for_settled"], ["task:source", "task:summarize"])

    def test_nested_scatter_and_collection_barrier(self) -> None:
        result = self.compile("""
step nested {
 run source
 scatter items {
  scatter .addresses { run enrich; }
 }
 run summarize
}
gate check {
 any items { any .addresses { eval .risk gte=(const)source.threshold; }; }
}
""")
        nodes = by_id(result)
        self.assertEqual(nodes["scatter:.addresses"]["parent_scatter"], "scatter:items")
        self.assertEqual(nodes["task:enrich"]["parent_scatter"], "scatter:.addresses")
        self.assertEqual(nodes["scatter:items"]["children"], ["scatter:.addresses"])
        self.assertEqual(nodes["task:enrich"]["scope"], ".")
        self.assertEqual(nodes["task:summarize"]["wait_for_settled"], ["scatter:items"])
        self.assertEqual(nodes["gate:check"]["wait_for_settled"], ["task:source", "scatter:items", "task:summarize"])
        self.assertFalse(any(k.startswith(".") for k in result["triggers"]))
        self.assertEqual(result["triggers"]["items"], ["scatter:items", "task:summarize"])

    def test_matching_nested_consumer_waits_on_local_scatter(self) -> None:
        catalog = (
            CATALOG
            + """
service local_summary {
 requires-facts .addresses
 provides-facts summary
 scope .
 timeout 1
}
"""
        )
        result = self.compile(
            """step x {
 run source
 scatter items {
  scatter .addresses { run enrich; }
  run local_summary
 }
}""",
            catalog,
        )
        self.assertEqual(by_id(result)["task:local_summary"]["wait_for_settled"], ["scatter:.addresses"])

    def test_enrichment_dependencies_and_no_parent_settlement_wait(self) -> None:
        catalog = (
            CATALOG
            + """
service classify { requires-facts .risk; provides-facts score; scope .; timeout 1; }
"""
        )
        nodes = by_id(self.compile("step x { run source; scatter items { run enrich; run classify; }; }", catalog))
        self.assertEqual(nodes["task:classify"]["wait_for_settled"], [])
        self.assertEqual(nodes["task:classify"]["wait_for_facts"], [".risk"])

    def test_hash_ignores_comments_whitespace_and_property_order(self) -> None:
        a = self.compile("step x { run source limit=10; }")
        b = self.compile("// comment\nstep x {\n run source limit=10\n}\n", CATALOG + "\n// comment")
        self.assertEqual(a, b)
        c = self.compile("step x { run source limit=11; }")
        self.assertNotEqual(a["version"], c["version"])
        d = self.compile("step x { run source limit=10; }", CATALOG.replace("0.9", "0.8"))
        self.assertNotEqual(a["version"], d["version"])

    def test_ids_are_unique_even_when_slug_has_a_suffix(self) -> None:
        nodes = self.compile("gate same {}\ngate same {}\ngate same-2 {}")["nodes"]
        self.assertEqual([n["id"] for n in nodes], ["gate:same", "gate:same-2", "gate:same-2-2"])

    def test_large_integers_and_annotations_are_preserved(self) -> None:
        result = self.compile("step x { run (service)source limit=9007199254740993; }")
        self.assertEqual(result["nodes"][0]["args"]["limit"], 9007199254740993)

    def test_operator_free_eval_and_not_are_preserved(self) -> None:
        gate = self.compile("gate x { not { eval dn; }; }")["nodes"][0]
        self.assertEqual(gate["condition"]["operands"][0], {"op": "not", "operand": {"op": "eval", "key": "dn"}})
        self.assertEqual(gate["wait_for_facts"], [])

    def test_membership_collection_is_validated(self) -> None:
        self.compile("step x { run source; }\ngate x { eval dn in=items; }")
        with self.assertRaisesRegex(CompileError, "no preceding producer"):
            self.compile("gate x { eval dn in=missing; }")

    def test_invalid_flows(self) -> None:
        cases = [
            ("step x { rn source; }", "unknown"),
            ("step x typo=1 {}", "unknown properties"),
            ("step x { run absent; }", "unknown service"),
            ("step x { run source typo=1; }", "undeclared argument"),
            ("step x { run source limit=#true; }", "expected number"),
            ("step x { run enrich; }", "requires a scatter"),
            ("step x { scatter .items {} }", "relative scatter"),
            ("gate x { eval .risk; }", "relative eval"),
            ("gate x { not {} }", "exactly one"),
            ('gate x { eval dn gt="x"; }', "expected number"),
            ("gate x { eval dn exists=1; }", "expected boolean"),
            ("gate x { eval dn eq=(const)source.unknown; }", "unknown constant"),
            ("step x { run summarize; }", "no producer"),
            ("step x { run source; run source; }", "overlapping output"),
            ("gate x { eval typo; }", "no preceding producer"),
            ("step x { run source limit=#inf; }", "finite JSON"),
        ]
        for flow, error in cases:
            with self.subTest(flow=flow), self.assertRaisesRegex(CompileError, error):
                self.compile(flow)

    def test_timeout_limit(self) -> None:
        maximum = 31_536_000_000
        flow = 'step "fetch" { run source; }'
        artifact = self.compile(flow, CATALOG.replace("timeout 100", f"timeout {maximum}"))
        task = by_id(artifact)["task:source"]
        self.assertEqual(task["timeout_ms"], maximum)
        validator = Draft202012Validator(json.loads((ROOT / "flow.schema.json").read_text()))
        validator.validate(artifact)
        task["timeout_ms"] = maximum + 1
        self.assertFalse(validator.is_valid(artifact))
        with self.assertRaisesRegex(CompileError, "timeout"):
            self.compile(flow, CATALOG.replace("timeout 100", f"timeout {maximum + 1}"))

    def test_invalid_catalogs(self) -> None:
        for catalog, error in [
            ("service x {}", "timeout"),
            ("service x { timeout 0; }", "positive"),
            ("service x { timeout 1; timeout 2; }", "exactly one"),
            ("service x { timeout 1; typo x; }", "unknown catalogue"),
            ("service x { timeout 1; provides-facts verdict_bad; }", "reserved"),
            ("service x { timeout 1; scope settled; provides-facts x; }", "reserved"),
            ('service x { timeout 1; arg (number)n "x"; }', "expected number"),
            ('service x { timeout 1; const a "x"; const a "y"; }', "duplicate constant"),
            ("service x { timeout 1; }\nservice x { timeout 1; }", "duplicate service"),
        ]:
            with self.subTest(catalog=catalog), self.assertRaisesRegex(CompileError, error):
                self.compile("", catalog)

    def test_fact_dependency_cycle_is_rejected(self) -> None:
        catalog = """service a { requires-facts b; provides-facts a; timeout 1; }
service b { requires-facts a; provides-facts b; timeout 1; }"""
        with self.assertRaisesRegex(CompileError, "cycle"):
            self.compile("step x { run a; run b; }", catalog)

    def test_gate_producer_cycle_is_rejected(self) -> None:
        with self.assertRaisesRegex(CompileError, "cycle"):
            self.compile("step x { run summarize; }\ngate x {}\nstep y { run source; }")

    def test_scatter_completion_cycle_is_rejected(self) -> None:
        catalog = (
            CATALOG
            + """service producer {
 requires-facts .addresses.0.risk; provides-facts addresses; scope .; timeout 1;
}"""
        )
        with self.assertRaisesRegex(CompileError, "cycle"):
            self.compile(
                """step x { run source; scatter items {
 run producer
 scatter .addresses { run enrich; }
}; }""",
                catalog,
            )

    def test_absolute_writes_from_scatter_are_rejected(self) -> None:
        with self.assertRaisesRegex(CompileError, "absolute output"):
            self.compile("step x { run source; scatter items { run summarize; }; }")

    def test_current_element_snapshot_does_not_wait_on_its_own_enrichment(self) -> None:
        catalog = CATALOG.replace("requires-facts .ip", "requires-facts .")
        self.compile("step x { run source; scatter items { run enrich; }; }", catalog)

    def test_absolute_nested_collection_cannot_create_duplicate_writers(self) -> None:
        with self.assertRaisesRegex(CompileError, "absolute output"):
            self.compile("step x { run source; scatter items { scatter items { run enrich; }; }; }")

    def test_nested_example_matches_generated_artifact(self) -> None:
        example = ROOT / "examples/nested-scatter"
        result = self.compile((example / "flow.kdl").read_text(), (example / "catalog.kdl").read_text())
        self.assertEqual(result, json.loads((example / "flow.json").read_text()))

    def test_root_schema_links_to_packaged_schema(self) -> None:
        root_schema = ROOT / "flow.schema.json"
        self.assertTrue(root_schema.is_symlink())
        self.assertEqual(root_schema.resolve(), ROOT / "src/thor_kfc/flow.schema.json")
        self.assertEqual(
            json.loads(files("thor_kfc").joinpath("flow.schema.json").read_text()),
            json.loads(root_schema.read_text()),
        )
        Draft202012Validator.check_schema(json.loads((ROOT / "flow.schema.json").read_text()))

    def test_full_example_matches_generated_artifact(self) -> None:
        example = ROOT / "examples/v2-flatdiesel"
        result = self.compile((example / "flow.kdl").read_text(), (example / "catalog.kdl").read_text())
        self.assertEqual(result, json.loads((example / "flow.json").read_text()))


class CliTests(unittest.TestCase):
    def test_compile_validate_and_failure_preserves_output(self) -> None:
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            flow, catalog, output = root / "flow.kdl", root / "catalog.kdl", root / "flow.json"
            flow.write_text("step x { run source; }")
            catalog.write_text(CATALOG)
            args = [str(catalog), str(flow)]
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(main(["validate", *args]), 0)
            self.assertEqual(main(["compile", *args, "-o", str(output)]), 0)
            original = output.read_bytes()
            with contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(main(["compile", *args, "-o", str(flow)]), 1)
                flow.write_text("step broken {")
                self.assertEqual(main(["compile", *args, "-o", str(output)]), 1)
            self.assertEqual(output.read_bytes(), original)
            self.assertEqual(sorted(p.name for p in root.iterdir()), ["catalog.kdl", "flow.json", "flow.kdl"])
