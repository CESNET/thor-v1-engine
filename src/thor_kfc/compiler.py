"""KFC lowering and dependency resolution over symbolic element paths."""

from __future__ import annotations

import re
from collections import defaultdict
from typing import Any

from thor_kfc.catalog import BASE_FACTS, key, matches, shape
from thor_kfc.models import CompiledNode, Service, Syntax, Value

Path = tuple[str, ...]


def resolve(text: str, context: Path) -> Path:
    if text == ".":
        return context
    return (context if text.startswith(".") else ()) + tuple(text.removeprefix(".").split("."))


def prefix(left: Path, right: Path) -> bool:
    return len(left) <= len(right) and all(
        a == b or (a.startswith("@") and (b.startswith("@") or b.isdigit())) or (b.startswith("@") and a.isdigit())
        for a, b in zip(left, right, strict=False)
    )


def related(left: Path, right: Path) -> bool:
    return prefix(left, right) or prefix(right, left)


class Compiler:
    def __init__(self, services: dict[str, Service]) -> None:
        self.services = services
        self.nodes: list[CompiledNode] = []
        self.ids: dict[str, int] = defaultdict(int)
        self.used_ids: set[str] = set()
        self.previous: str | None = None
        self.gate_reads: dict[str, list[Path]] = {}

    def unique(self, base: str) -> str:
        self.ids[base] += 1
        candidate = base if self.ids[base] == 1 else f"{base}-{self.ids[base]}"
        while candidate in self.used_ids:
            self.ids[base] += 1
            candidate = f"{base}-{self.ids[base]}"
        self.used_ids.add(candidate)
        return candidate

    def literal(self, value: Value, node: Syntax) -> Any:
        if value.tag != "const":
            if value.tag not in (None, "string", "number", "bool", "boolean", "null", "key"):
                raise node.source.fail(f"unknown value annotation {value.tag!r}")
            return value.value
        reference = value.value
        if not isinstance(reference, str) or "." not in reference:
            raise node.source.fail("constant reference must be service.constant")
        service, constant = reference.split(".", 1)
        if service not in self.services or constant not in self.services[service].constants:
            raise node.source.fail(f"unknown constant {reference!r}")
        return self.services[service].constants[constant]

    def condition(self, node: Syntax, context: Path = ()) -> tuple[dict[str, Any], list[Path]]:
        reads: list[Path] = []
        if node.name == "eval":
            shape(node, 1, 1, {"eq", "ne", "lt", "lte", "gt", "gte", "exists", "in"})
            name = key(node.args[0], node)
            if name.startswith(".") and not context:
                raise node.source.fail("relative eval outside an iterator")
            reads.append(resolve(name, context))
            result: dict[str, Any] = {"op": "eval", "key": name}
            for op, raw in node.props.items():
                val = self.literal(raw, node)
                expected = "number" if op in ("lt", "lte", "gt", "gte") else "boolean" if op == "exists" else None
                if expected and not matches(val, expected):
                    raise node.source.fail(f"{op}: expected {expected}")
                if op == "in":
                    # The SPEC defines in's operand as a collection fact key.
                    path = key(Value(val), node)
                    if path.startswith(".") and not context:
                        raise node.source.fail("relative membership key outside an iterator")
                    reads.append(resolve(path, context))
                result[op] = val
            return result, reads
        if node.name not in ("all", "any", "not", "gate"):
            raise node.source.fail(f"unknown condition {node.name!r}")
        shape(
            node,
            1 if node.name == "gate" else 0,
            1 if node.name != "not" else 0,
            {"case"} if node.name == "gate" else set(),
            children=True,
        )
        result = {"op": "all" if node.name == "gate" else node.name}
        if node.name in ("all", "any") and node.args:
            name = key(node.args[0], node)
            if name.startswith(".") and not context:
                raise node.source.fail("relative iterator outside an iterator")
            collection = resolve(name, context)
            reads.append(collection)
            context = (*collection, "@iterator")
            result["key"] = name
        operands = []
        for child in node.children:
            operand, child_reads = self.condition(child, context)
            operands.append(operand)
            reads.extend(child_reads)
        if node.name == "not":
            if len(operands) != 1:
                raise node.source.fail("not requires exactly one condition")
            result["operand"] = operands[0]
        else:
            result["operands"] = operands
        return result, reads

    def emit(self, node: Syntax, parent: str | None = None, context: Path = ()) -> str:
        if node.name not in ("run", "scatter"):
            raise node.source.fail(f"unknown step/scatter statement {node.name!r}")
        if node.name == "scatter":
            shape(node, 1, 1, children=True)
            collection = key(node.args[0], node)
            if collection.startswith(".") and parent is None:
                raise node.source.fail("relative scatter at flow root")
            ident = self.unique(f"scatter:{collection}")
            data = self.base(ident, "scatter", context, node)
            data.update(
                parent_scatter=parent,
                scatter_collection=collection,
                children=[],
                wait_for_facts=[collection] + ([self.previous] if self.previous else []),
            )
            child_context = (*resolve(collection, context), f"@{ident}")
            data["children"] = [self.emit(child, ident, child_context) for child in node.children]
            return ident
        shape(node, 1, 1, set(node.props))
        name = node.args[0].value
        if name not in self.services:
            raise node.source.fail(f"unknown service {name!r}")
        service = self.services[name]
        if parent is None and (
            any(k.startswith(".") for k in service.requires) or (service.scope or "").startswith(".")
        ):
            raise node.source.fail(f"{name}: relative service contract requires a scatter")
        args = {k: arg.default for k, arg in service.arguments.items() if arg.has_default}
        for label, raw in node.props.items():
            if label not in service.arguments:
                raise node.source.fail(f"{name}: undeclared argument {label!r}")
            val = self.literal(raw, node)
            if not matches(val, service.arguments[label].type):
                raise node.source.fail(f"{label}: expected {service.arguments[label].type}")
            args[label] = val
        ident = self.unique(f"task:{name}")
        data = self.base(ident, "task", context, node)
        data.update(
            service=name,
            parent_scatter=parent,
            scope=service.scope,
            produces=list(service.provides),
            timeout_ms=service.timeout_ms,
            accepted_args={k: v.type for k, v in service.arguments.items()},
            wait_for_facts=list(dict.fromkeys([*service.requires, *([self.previous] if self.previous else [])])),
        )
        if args:
            data["args"] = args
        compiled = self.nodes[-1]
        for fact in service.provides:
            scope = resolve(service.scope, context) if service.scope else ()
            output = (*scope, *fact.split("."))
            if parent:
                by_id = {n.data["id"]: n for n in self.nodes}
                ancestor_ids = self.ancestors(compiled, by_id)
                if any(f"@{ancestor}" not in output for ancestor in ancestor_ids):
                    raise node.source.fail("scatter instances cannot share an absolute output path")
            compiled.outputs.append(output)
        return ident

    def base(self, ident: str, kind: str, context: Path, node: Syntax) -> dict[str, Any]:
        data: dict[str, Any] = {
            "id": ident,
            "kind": kind,
            "wait_for_facts": [],
            "wait_for_settled": [],
            "produces": [],
            "scope": None,
        }
        self.nodes.append(CompiledNode(data, node.source, context))
        return data

    def compile(self, flow: tuple[Syntax, ...]) -> list[dict[str, Any]]:
        siblings: list[str] = []
        for block in flow:
            if block.name == "step":
                shape(block, 1, 1, children=True)
                if not isinstance(block.args[0].value, str):
                    raise block.source.fail("step description must be a string")
                siblings.extend(self.emit(child) for child in block.children)
            elif block.name == "gate":
                condition, reads = self.condition(block)
                description = block.args[0].value
                if not isinstance(description, str):
                    raise block.source.fail("gate description must be a string")
                slug = re.sub(r"[^a-z0-9]+", "-", description.lower()).strip("-") or "gate"
                ident = self.unique(f"gate:{slug}")
                data = self.base(ident, "gate", (), block)
                marker = f"gate-pass:{ident.removeprefix('gate:')}"
                case = self.literal(block.props["case"], block) if "case" in block.props else None
                if "case" in block.props and not isinstance(case, str):
                    raise block.source.fail("gate case must be a string")
                data.update(
                    wait_for_settled=list(siblings),
                    wait_for_facts=[self.previous] if self.previous else [],
                    produces=[marker],
                    case=case,
                    condition=condition,
                    on_pass=marker,
                    on_halt=case if case is not None else "halted",
                )
                self.nodes[-1].outputs = [(marker,)]
                self.gate_reads[ident] = reads
                self.previous = marker
                siblings = []
            else:
                raise block.source.fail(f"unknown top-level construct {block.name!r}")
        self.dependencies()
        return [n.data for n in self.nodes]

    def dependencies(self) -> None:
        by_id = {n.data["id"]: n for n in self.nodes}
        outputs = [(path, n) for n in self.nodes for path in n.outputs]
        for index, (path, owner) in enumerate(outputs):
            for other, producer in outputs[:index]:
                if related(path, other):
                    small, big = (path, other) if len(path) <= len(other) else (other, path)
                    # Collection values may be extended by per-element facts.
                    if not any(p.startswith("@") for p in big[len(small) :]):
                        raise owner.source.fail(f"overlapping output with {producer.data['id']}: {'.'.join(path)}")
        edges: dict[str, set[str]] = {ident: set() for ident in by_id}
        for node in self.nodes:
            ident = node.data["id"]
            parent = node.data.get("parent_scatter")
            if parent:
                # Child activation needs the parent's collection and gate,
                # not the parent's terminal settlement.
                edges[ident].update(self.producers_for_parent(by_id[parent], outputs))
            for name in node.data["wait_for_facts"]:
                path = resolve(name, node.context)
                producers = self.producers(path, outputs)
                if not producers and path[0] not in BASE_FACTS:
                    raise node.source.fail(f"no producer for required fact {name!r}")
                edges[ident].update(n.data["id"] for n in producers)
                if node.data["kind"] == "task":
                    for scatter in self.nodes:
                        if scatter.data["kind"] != "scatter":
                            continue
                        collection = resolve(scatter.data["scatter_collection"], scatter.context)
                        if prefix(path, collection):
                            ancestors = self.ancestors(node, by_id)
                            if scatter.data["id"] in ancestors:
                                continue
                            barrier = scatter
                            # Lift until the scatter's parent is in the consumer's context.
                            while barrier.data.get("parent_scatter") not in (None, *ancestors):
                                barrier = by_id[barrier.data["parent_scatter"]]
                            if barrier.data["id"] not in node.data["wait_for_settled"]:
                                node.data["wait_for_settled"].append(barrier.data["id"])
            edges[ident].update(node.data["wait_for_settled"])
            if node.data["kind"] == "scatter":
                edges[ident].update(node.data["children"])
        for ident, reads in self.gate_reads.items():
            gate = by_id[ident]
            preceding = self.nodes[: self.nodes.index(gate)]
            for path in reads:
                if path[0] in BASE_FACTS:
                    continue
                if not any(related(path, out) for n in preceding for out in n.outputs):
                    raise gate.source.fail(f"no preceding producer for gate fact {'.'.join(path)!r}")
        visiting: set[str] = set()
        visited: set[str] = set()

        def visit(ident: str) -> None:
            if ident in visiting:
                raise by_id[ident].source.fail(f"dependency cycle involving {ident}")
            if ident in visited:
                return
            visiting.add(ident)
            for dependency in sorted(edges[ident]):
                visit(dependency)
            visiting.remove(ident)
            visited.add(ident)

        for ident in by_id:
            visit(ident)

    @staticmethod
    def ancestors(node: CompiledNode, by_id: dict[str, CompiledNode]) -> list[str]:
        result = []
        parent = node.data.get("parent_scatter")
        while parent:
            result.append(parent)
            parent = by_id[parent].data.get("parent_scatter")
        return result

    @staticmethod
    def producers(path: Path, outputs: list[tuple[Path, CompiledNode]]) -> list[CompiledNode]:
        # A whole collection already exists before enrichment. Prefer its
        # writer (or a more specific field writer) over descendant enrichers.
        ancestors = [(out, n) for out, n in outputs if prefix(out, path)]
        if ancestors:
            depth = max(len(out) for out, _ in ancestors)
            return [n for out, n in ancestors if len(out) == depth]
        return [n for out, n in outputs if prefix(path, out)]

    @classmethod
    def producers_for_parent(cls, parent: CompiledNode, outputs: list[tuple[Path, CompiledNode]]) -> set[str]:
        return {
            n.data["id"]
            for name in parent.data["wait_for_facts"]
            for n in cls.producers(resolve(name, parent.context), outputs)
        }
