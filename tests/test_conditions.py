from __future__ import annotations

import unittest

from thor_engine.conditions import ConditionError, evaluate, validate

DOCUMENT = {
    "lex_score": 0.92,
    "label": "malicious",
    "blocked": True,
    "zero": 0,
    "known_labels": ["malicious", "spam"],
    "dns": {
        "ip_addresses": [
            {"ip": "192.0.2.1", "rtt": {"avg": 3}},
            {"ip": "192.0.2.2", "rtt": {"avg": 7}},
        ],
        "ports": [80, 443],
    },
}


def check(key: str, **operators: object) -> dict:
    return {"op": "eval", "key": key, **operators}


class EvalTests(unittest.TestCase):
    def assertHolds(self, condition: dict) -> None:
        self.assertTrue(evaluate(condition, DOCUMENT), condition)

    def assertFails(self, condition: dict) -> None:
        self.assertFalse(evaluate(condition, DOCUMENT), condition)

    def test_comparisons(self) -> None:
        self.assertHolds(check("lex_score", gt=0.9, lte=0.92))
        self.assertFails(check("lex_score", gt=0.9, lt=0.92))
        self.assertHolds(check("label", eq="malicious"))
        self.assertHolds(check("label", ne="benign"))

    def test_ordering_a_value_that_is_not_a_number_fails_with_a_warning(self) -> None:
        with self.assertLogs("thor_engine.conditions", "WARNING") as logs:
            self.assertFails(check("label", gt=1))

        self.assertIn("label is 'malicious', not a number", logs.output[0])

    def test_every_operator_but_exists_is_false_for_a_missing_fact(self) -> None:
        self.assertFails(check("missing", ne="anything"))
        self.assertFails(check("missing", lt=1))
        self.assertHolds(check("missing", exists=False))
        self.assertFails(check("lex_score", exists=False))
        self.assertHolds({"op": "not", "operand": check("missing", gt=0.9)})

    def test_bare_eval_is_a_truthiness_test(self) -> None:
        self.assertHolds(check("blocked"))
        self.assertFails(check("zero"))
        self.assertFails(check("missing"))

    def test_json_booleans_are_not_numbers(self) -> None:
        self.assertFails(check("blocked", eq=1))
        self.assertFails(check("zero", eq=False))

    def test_membership_in_a_literal_or_a_fact_collection(self) -> None:
        self.assertHolds(check("label", **{"in": ["spam", "malicious"]}))
        self.assertHolds(check("label", **{"in": "known_labels"}))
        self.assertFails(check("label", **{"in": "missing"}))

    def test_nested_paths_and_list_indexes(self) -> None:
        self.assertHolds(check("dns.ip_addresses.1.rtt.avg", eq=7))
        self.assertFails(check("dns.ip_addresses.5.rtt.avg", exists=True))


class GroupTests(unittest.TestCase):
    def test_all_any_not(self) -> None:
        condition = {
            "op": "all",
            "operands": [
                {"op": "any", "operands": [check("missing", gt=1), check("lex_score", gt=0.9)]},
                {"op": "not", "operand": check("label", eq="benign")},
            ],
        }
        self.assertTrue(evaluate(condition, DOCUMENT))

    def test_iterator_groups_resolve_relative_keys_per_element(self) -> None:
        all_fast = {"op": "all", "key": "dns.ip_addresses", "operands": [check(".rtt.avg", lt=5)]}
        any_fast = {"op": "any", "key": "dns.ip_addresses", "operands": [check(".rtt.avg", lt=5)]}
        any_https = {"op": "any", "key": "dns.ports", "operands": [check(".", eq=443)]}

        self.assertFalse(evaluate(all_fast, DOCUMENT))
        self.assertTrue(evaluate(any_fast, DOCUMENT))
        self.assertTrue(evaluate(any_https, DOCUMENT))

    def test_iterator_over_a_missing_collection_is_false(self) -> None:
        condition = {"op": "all", "key": "dns.nothing", "operands": [check(".", exists=True)]}

        self.assertFalse(evaluate(condition, DOCUMENT))

    def test_relative_key_outside_an_iterator_is_missing(self) -> None:
        self.assertFalse(evaluate(check(".rtt"), DOCUMENT))


class ValidateTests(unittest.TestCase):
    def test_rejects_unknown_ops_and_operators(self) -> None:
        for broken in (
            {"op": "xor", "operands": []},
            {"op": "eval", "key": "a", "like": "b"},
            {"op": "eval", "key": "a", "exists": "yes"},
            {"op": "eval", "key": "a", "gte": "0.9"},
            {"op": "eval", "key": "a", "lt": True},
            {"op": "all", "operands": [{"op": "eval"}]},
            None,
        ):
            with self.subTest(broken=broken), self.assertRaises(ConditionError):
                validate(broken)


if __name__ == "__main__":
    unittest.main()
