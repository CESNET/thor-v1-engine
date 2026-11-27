"""Source syntax and service contracts, independent of the execution engine."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class CompileError(ValueError):
    """Invalid source or graph, suitable for displaying directly to an author."""


@dataclass(frozen=True)
class Source:
    path: str
    line: int
    column: int

    def fail(self, message: str) -> CompileError:
        location = f"{self.path}:{self.line}:{self.column}" if self.line else self.path
        return CompileError(f"{location}: {message}")


@dataclass(frozen=True)
class Value:
    value: Any
    tag: str | None = None


@dataclass(frozen=True)
class Syntax:
    name: str
    args: tuple[Value, ...]
    props: dict[str, Value]
    children: tuple[Syntax, ...]
    source: Source
    tag: str | None = None


@dataclass(frozen=True)
class Argument:
    type: str
    default: Any = None
    has_default: bool = False


@dataclass(frozen=True)
class Service:
    name: str
    requires: tuple[str, ...]
    provides: tuple[str, ...]
    scope: str | None
    timeout_ms: int | float
    arguments: dict[str, Argument]
    constants: dict[str, Any]
    source: Source


@dataclass
class CompiledNode:
    data: dict[str, Any]
    source: Source
    context: tuple[str, ...] = ()
    outputs: list[tuple[str, ...]] = field(default_factory=list)
