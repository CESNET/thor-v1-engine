"""KDL v2 adapter. ckdl has no source spans, so diagnostics use node paths."""

from __future__ import annotations

import math
from typing import Any

import ckdl

from thor_kfc.models import CompileError, Source, Syntax, Value


def parse(text: str, path: str) -> tuple[Syntax, ...]:
    def value(raw: Any, source: Source) -> Value:
        result = raw.value if isinstance(raw, ckdl.Value) else raw
        if isinstance(result, float) and not math.isfinite(result):
            raise source.fail("KFC requires finite JSON numbers")
        return Value(result, raw.type_annotation if isinstance(raw, ckdl.Value) else None)

    def nodes(raw_nodes: Any, parent: str = "") -> tuple[Syntax, ...]:
        result = []
        for index, raw in enumerate(raw_nodes, 1):
            label = f"{parent}/{raw.name}[{index}]"
            source = Source(f"{path}:{label}", 0, 0)
            result.append(
                Syntax(
                    raw.name,
                    tuple(value(v, source) for v in raw.args),
                    {k: value(v, source) for k, v in raw.properties.items()},
                    nodes(raw.children, label),
                    source,
                    raw.type_annotation,
                )
            )
        return tuple(result)

    try:
        return nodes(ckdl.parse(text, version=2).nodes)
    except ckdl.ParseError as exc:
        raise CompileError(f"{path}: KDL syntax error: {exc}") from exc
    except (RecursionError, OverflowError) as exc:
        raise CompileError(f"{path}: source exceeds parser nesting or numeric limits") from exc
