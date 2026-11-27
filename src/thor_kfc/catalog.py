"""Interpret and validate the deployment-time catalogue."""

from __future__ import annotations

import re
from typing import Any

from thor_kfc.models import Argument, Service, Syntax, Value

MAX_TIMEOUT_MS = 365 * 24 * 3600 * 1000
BASE_FACTS = {"dn", "origin", "args", "enlisted_at", "flow_version"}
TYPES = {"string", "number", "boolean", "null", "collection"}


def type_name(tag: str | None) -> str:
    return "boolean" if tag == "bool" else tag or "string"


def matches(value: Any, kind: str) -> bool:
    return {
        "string": isinstance(value, str),
        "number": type(value) in (int, float),
        "boolean": type(value) is bool,
        "null": value is None,
        "collection": isinstance(value, list),
    }.get(kind, False)


def key(value: Value, node: Syntax, *, relative: bool = True) -> str:
    text = value.value
    if not isinstance(text, str) or not text or (text.startswith(".") and not relative):
        raise node.source.fail("expected a fact path")
    parts = text.removeprefix(".").split(".") if text != "." else []
    if any(not re.fullmatch(r"[\w-]+", part) for part in parts):
        raise node.source.fail(f"invalid fact path {text!r}")
    return text


def reserved(path: str) -> bool:
    root = path.split(".")[0]
    return root in BASE_FACTS | {"state", "settled"} or root.startswith(("verdict", "gate-pass:"))


def shape(node: Syntax, minimum: int, maximum: int, props: set[str] | None = None, *, children: bool = False) -> None:
    if not minimum <= len(node.args) <= maximum:
        raise node.source.fail(f"{node.name}: expected {minimum}..{maximum} positional arguments")
    unknown = set(node.props) - (props or set())
    if unknown:
        raise node.source.fail(f"{node.name}: unknown properties: {', '.join(sorted(unknown))}")
    if node.children and not children:
        raise node.source.fail(f"{node.name}: children are not allowed")
    if node.tag not in (None, node.name):
        raise node.source.fail(f"unknown node annotation {node.tag!r}")


def read_catalog(nodes: tuple[Syntax, ...]) -> dict[str, Service]:
    services = {}
    for node in nodes:
        if node.name != "service":
            raise node.source.fail(f"unknown catalogue node {node.name!r}")
        shape(node, 1, 1, children=True)
        name = node.args[0].value
        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z_][\w-]*", name):
            raise node.source.fail("service name must be an identifier")
        if name in services:
            raise node.source.fail(f"duplicate service {name!r}")
        requires: list[str] = []
        provides: list[str] = []
        arguments: dict[str, Argument] = {}
        constants: dict[str, Any] = {}
        scope = None
        timeout: int | float | None = None
        seen = set()
        for child in node.children:
            kind = child.name
            if kind in ("requires-facts", "provides-facts"):
                shape(child, 1, 10000)
                target = requires if kind == "requires-facts" else provides
                for entry in child.args:
                    fact = key(entry, child, relative=kind == "requires-facts")
                    if fact in target:
                        raise child.source.fail(f"duplicate {kind} entry {fact!r}")
                    if kind == "provides-facts" and reserved(fact):
                        raise child.source.fail(f"reserved output namespace {fact!r}")
                    target.append(fact)
            elif kind == "scope":
                shape(child, 1, 1)
                if kind in seen:
                    raise child.source.fail("duplicate scope")
                scope = key(child.args[0], child)
            elif kind == "timeout":
                shape(child, 1, 1)
                timeout = child.args[0].value
                if kind in seen or not matches(timeout, "number") or not 0 < timeout <= MAX_TIMEOUT_MS:
                    raise child.source.fail(
                        f"exactly one positive numeric timeout of at most {MAX_TIMEOUT_MS} ms is required"
                    )
            elif kind in ("arg", "const"):
                shape(child, 1 if kind == "arg" else 2, 2)
                entry = child.args[0]
                label = entry.value
                if not isinstance(label, str) or not re.fullmatch(r"[A-Za-z_][\w-]*", label):
                    raise child.source.fail(f"invalid {kind} name")
                typ = type_name(entry.tag)
                if typ not in TYPES:
                    raise child.source.fail(f"unsupported argument/constant type {typ!r}")
                if len(child.args) == 2 and not matches(child.args[1].value, typ):
                    raise child.source.fail(f"{label}: expected {typ} value")
                if kind == "arg":
                    if label in arguments:
                        raise child.source.fail(f"duplicate argument {label!r}")
                    arguments[label] = Argument(
                        typ, child.args[1].value if len(child.args) == 2 else None, len(child.args) == 2
                    )
                else:
                    if label in constants:
                        raise child.source.fail(f"duplicate constant {label!r}")
                    constants[label] = child.args[1].value
            else:
                raise child.source.fail(f"unknown catalogue statement {kind!r}")
            seen.add(kind)
        if timeout is None:
            raise node.source.fail(f"{name}: required timeout is missing")
        for fact in provides:
            if reserved(f"{scope}.{fact}" if scope and not scope.startswith(".") else fact):
                raise node.source.fail("output scope collides with reserved engine namespace")
        services[name] = Service(
            name, tuple(requires), tuple(provides), scope, timeout, arguments, constants, node.source
        )
    return services
