"""Deterministic artifacts and the shared, packaged JSON Schema."""

from __future__ import annotations

import hashlib
import json
from importlib.resources import files
from typing import Any

from jsonschema import Draft202012Validator

from thor_kfc.models import CompileError, Syntax


def canonical(nodes: tuple[Syntax, ...]) -> list[Any]:
    return [
        {
            "name": n.name,
            "tag": n.tag,
            "args": [[v.tag, v.value] for v in n.args],
            "props": {k: [v.tag, v.value] for k, v in sorted(n.props.items())},
            "children": canonical(n.children),
        }
        for n in nodes
    ]


def build(nodes: list[dict[str, Any]], flow: tuple[Syntax, ...], catalog: tuple[Syntax, ...]) -> dict[str, Any]:
    content = json.dumps(
        {"flow": canonical(flow), "catalog": canonical(catalog)},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    )
    triggers: dict[str, list[str]] = {}
    for node in nodes:
        for key in node["wait_for_facts"]:
            if not key.startswith("."):
                triggers.setdefault(key, []).append(node["id"])
    artifact = {
        "schema_version": 1,
        "version": hashlib.sha256(content.encode()).hexdigest(),
        "nodes": nodes,
        "triggers": triggers,
    }
    schema = json.loads(files("thor_kfc").joinpath("flow.schema.json").read_text())
    errors = list(Draft202012Validator(schema).iter_errors(artifact))
    if errors:
        raise CompileError(f"invalid compiled artifact: {errors[0].message}")
    return artifact
