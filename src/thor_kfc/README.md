# KFC prototype

The authoring toolchain validates a service catalog and KDL v2 flow, then
produces a self-contained artifact without importing the engine or accessing
Kafka/Redis. Requires Python 3.14; install dependencies with `uv sync`.

```sh
uv run thor-kfc validate examples/v2-flatdiesel/catalog.kdl examples/v2-flatdiesel/flow.kdl
uv run thor-kfc compile examples/v2-flatdiesel/catalog.kdl examples/v2-flatdiesel/flow.kdl -o /tmp/flow.json
uv run python -m unittest discover -s tests -p test_kfc.py
```

The Python API is `thor_kfc.compile_flow(flow_text, catalog_text,
flow_path=..., catalog_path=...)`. It returns a JSON-compatible artifact or
raises `CompileError`. Catalog parsing/validation is independently available
through `parser.parse` and `catalog.read_catalog`. The CLI validates the same
pipeline for both commands, returns 1 on source/I/O errors, and writes output
atomically only after compilation and JSON Schema validation succeed.

Compilation has three stages: interpret source and catalog; lower steps,
gates and nested scatters to flat node templates; resolve producer edges,
collection enrichment barriers and implicit scatter completion dependencies,
then reject overlapping writers and cycles. Fact annotations are advisory:
collection-element fields cannot be proven present from their parent catalog
contract. Argument/default/constant types and operator operand types are checked.

A gate requires the previous gate's pass fact and waits on root tasks/scatters
since the previous gate. Condition facts never become required fact waits.
Nested scatters use direct parent links; scopes remain catalog scopes. Consumers
of whole collections wait for enrichment summaries in the appropriate context.
`examples/nested-scatter` demonstrates two levels and a whole-collection consumer.

The version is SHA-256 over compact, sorted-key, ASCII-escaped JSON with keys
`flow` and `catalog`. Each is the parsed node list, recursively represented as
`name`, `tag`, `args` (pairs of annotation and value), `props` (property names to
annotation/value pairs), and `children`. Node/argument order and annotations
are preserved; comments, whitespace and property order are ignored. The whole
catalog is included, even unused services. Standard KDL duplicate-property
semantics apply: the final value wins. Non-finite numbers are rejected.

The authoritative schema is `src/thor_kfc/flow.schema.json`, bundled into
installed wheels so validation works outside a repository checkout. The root
`flow.schema.json` is a symlink to that file, preserving the public contract path. The compiler deliberately does not use the engine's incomplete
artifact loader as its validator.

Prototype limitations: ckdl exposes no source spans, so semantic diagnostics
identify the file and structural node path (e.g. `/service[1]/arg[2]`), while
syntax errors identify the file. Graph validation conservatively treats multiple
writers to overlapping paths as errors, and absolute writes by scatter tasks
are rejected. This tool does not simulate runtime instance expansion, service
results, settlement, timeout handling or failure propagation. Those belong to
the engine and are described in SPEC.md.
