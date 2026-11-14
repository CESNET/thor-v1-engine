"""Standalone service catalogue and KFC compiler API."""

from __future__ import annotations

from typing import Any

from thor_kfc.artifact import build
from thor_kfc.catalog import read_catalog
from thor_kfc.compiler import Compiler
from thor_kfc.models import CompileError
from thor_kfc.parser import parse

__all__ = ["CompileError", "compile_flow"]


def compile_flow(
    flow: str, catalog: str, *, flow_path: str = "<flow>", catalog_path: str = "<catalog>"
) -> dict[str, Any]:
    """Validate both sources and compile a self-contained, schema-checked artifact."""
    catalogue = parse(catalog, catalog_path)
    services = read_catalog(catalogue)
    syntax = parse(flow, flow_path)
    return build(Compiler(services).compile(syntax), syntax, catalogue)
