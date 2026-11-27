"""Evaluation of compiled gate conditions against a domain document.

Every operator except ``exists`` is false for a missing fact. Inside an
iterator group (``all``/``any`` with a ``key``) a relative key such as
``.rtt.avg`` resolves against the current element and ``.`` is the element
itself.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Mapping
from typing import Any


class ConditionError(ValueError):
    """A compiled condition is malformed."""


log = logging.getLogger(__name__)

MISSING = object()
_GROUP_OPS = {"all": all, "any": any}
_ORDERED_OPS = ("lt", "lte", "gt", "gte")


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _json_equal(left: Any, right: Any) -> bool:
    # JSON true is not 1, although Python says otherwise.
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left == right
    return left == right


def _ordered(compare: Callable[[Any, Any], bool]) -> Callable[[Any, Any], bool]:
    return lambda value, bound: _is_number(value) and _is_number(bound) and compare(value, bound)


_COMPARATORS: dict[str, Callable[[Any, Any], bool]] = {
    "eq": _json_equal,
    "ne": lambda value, expected: not _json_equal(value, expected),
    "lt": _ordered(lambda value, bound: value < bound),
    "lte": _ordered(lambda value, bound: value <= bound),
    "gt": _ordered(lambda value, bound: value > bound),
    "gte": _ordered(lambda value, bound: value >= bound),
}
OPERATORS = frozenset(_COMPARATORS) | {"exists", "in"}


def lookup(document: Any, path: str) -> Any:
    """Value at a dotted path, or ``MISSING``."""
    value = document
    for part in path.split("."):
        if isinstance(value, dict):
            if part not in value:
                return MISSING
            value = value[part]
        elif isinstance(value, list) and part.isdigit() and int(part) < len(value):
            value = value[int(part)]
        else:
            return MISSING
    return value


def has_fact(document: Mapping[str, Any], path: str) -> bool:
    return lookup(document, path) is not MISSING


def evaluate(condition: Mapping[str, Any], document: Mapping[str, Any]) -> bool:
    return _Evaluation(document).run(condition, MISSING)


def validate(condition: Any) -> None:
    """Reject a malformed tree at deploy time rather than mid-flow."""
    if not isinstance(condition, Mapping):
        raise ConditionError(f"condition must be an object, got {condition!r}")
    op = condition.get("op")
    if op in _GROUP_OPS:
        operands = condition.get("operands")
        if not isinstance(operands, list):
            raise ConditionError(f"{op} needs an operands array")
        for operand in operands:
            validate(operand)
    elif op == "not":
        validate(condition.get("operand"))
    elif op == "eval":
        if not isinstance(condition.get("key"), str) or not condition["key"]:
            raise ConditionError("eval needs a key")
        unknown = set(condition) - OPERATORS - {"op", "key"}
        if unknown:
            raise ConditionError("unknown eval operators: " + ", ".join(sorted(unknown)))
        if "exists" in condition and not isinstance(condition["exists"], bool):
            raise ConditionError("exists takes a boolean")
        if any(name in condition and not _is_number(condition[name]) for name in _ORDERED_OPS):
            raise ConditionError(f"{', '.join(_ORDERED_OPS)} take a number")
    else:
        raise ConditionError(f"unknown condition op {op!r}")


class _Evaluation:
    def __init__(self, document: Mapping[str, Any]) -> None:
        self._document = document

    def run(self, condition: Mapping[str, Any], element: Any) -> bool:
        op = condition["op"]
        if op == "eval":
            return self._eval(condition, element)
        if op == "not":
            return not self.run(condition["operand"], element)
        combine = _GROUP_OPS[op]
        operands = condition["operands"]
        if "key" not in condition:
            return combine(self.run(operand, element) for operand in operands)
        items = self._collection(self._resolve(condition["key"], element))
        if items is None:
            return False
        return combine(combine(self.run(operand, item) for operand in operands) for item in items)

    def _eval(self, condition: Mapping[str, Any], element: Any) -> bool:
        value = self._resolve(condition["key"], element)
        present = value is not MISSING
        operators = {name: arg for name, arg in condition.items() if name not in ("op", "key")}
        if not operators:
            return present and bool(value)
        for name, expected in operators.items():
            if name == "exists":
                holds = present is expected
            elif not present:
                return False
            elif name == "in":
                holds = self._contains(expected, value, element)
            else:
                holds = _COMPARATORS[name](value, expected)
                if name in _ORDERED_OPS and not _is_number(value):
                    # A service sending "0.95" for a score would otherwise keep the gate open unnoticed.
                    log.warning(
                        "%s: %s is %.60r, not a number, so %s %s is false",
                        self._document.get("dn"),
                        condition["key"],
                        value,
                        name,
                        expected,
                    )
            if not holds:
                return False
        return True

    def _contains(self, collection: Any, value: Any, element: Any) -> bool:
        if isinstance(collection, str):
            collection = self._resolve(collection, element)
        items = self._collection(collection)
        return items is not None and any(_json_equal(value, item) for item in items)

    def _resolve(self, key: str, element: Any) -> Any:
        if not key.startswith("."):
            return lookup(self._document, key)
        if element is MISSING:
            return MISSING
        return element if key == "." else lookup(element, key[1:])

    @staticmethod
    def _collection(value: Any) -> Iterable[Any] | None:
        if isinstance(value, list):
            return value
        if isinstance(value, dict):
            return value.values()
        return None
