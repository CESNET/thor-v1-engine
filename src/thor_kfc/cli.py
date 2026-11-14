"""Validate KFC or compile it to an atomically replaced artifact."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path

from thor_kfc import CompileError, compile_flow


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="thor-kfc",
        description="Validate a THOR service catalog and KDL flow, or compile them into a flow.json artifact.",
        epilog="Examples: thor-kfc validate catalog.kdl flow.kdl; "
        "thor-kfc compile catalog.kdl flow.kdl -o flow.json",
    )
    commands = parser.add_subparsers(dest="command", required=True, title="commands")
    for name, description in (
        ("validate", "Check the catalog, flow, and compiled graph without writing an artifact."),
        ("compile", "Validate and compile the catalog and flow into a JSON artifact."),
    ):
        command = commands.add_parser(name, help=description, description=description)
        command.add_argument("catalog", type=Path, help="service catalog in KDL format")
        command.add_argument("flow", type=Path, help="KFC flow in KDL format")
        if name == "compile":
            command.add_argument("-o", "--output", required=True, type=Path, help="compiled JSON artifact path")
    args = parser.parse_args(argv)
    try:
        artifact = compile_flow(
            args.flow.read_text(encoding="utf-8"),
            args.catalog.read_text(encoding="utf-8"),
            flow_path=str(args.flow),
            catalog_path=str(args.catalog),
        )
        if args.command == "compile":
            output = args.output
            if output.resolve() in (args.flow.resolve(), args.catalog.resolve()):
                raise CompileError("output must not overwrite a source file")
            temporary = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w", encoding="utf-8", dir=output.parent, prefix=f".{output.name}.", delete=False
                ) as handle:
                    temporary = Path(handle.name)
                    json.dump(artifact, handle, indent=2, ensure_ascii=True, allow_nan=False)
                    handle.write("\n")
                os.replace(temporary, output)
            finally:
                if temporary is not None:
                    temporary.unlink(missing_ok=True)
        else:
            print(f"Valid: {len(artifact['nodes'])} nodes; version {artifact['version']}")
    except (CompileError, OSError, UnicodeError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    return 0
