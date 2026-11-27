# Nested scatter compilation

`dns_collector` produces `dns.answers`, a list of answer objects containing
`addresses` lists. The inner scatter enriches each address with `risk`.
`summarize` waits for the root scatter's complete subtree before reading the
whole answers collection. The gate uses matching nested collection iterators.

```sh
uv run thor-kfc validate examples/nested-scatter/catalog.kdl examples/nested-scatter/flow.kdl
uv run thor-kfc compile examples/nested-scatter/catalog.kdl examples/nested-scatter/flow.kdl -o /tmp/nested-flow.json
```

The compiled artifact is a compiler fixture. Running its instances requires
the engine owner to implement the updated scatter/message contracts in SPEC.md.
