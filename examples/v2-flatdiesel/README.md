# Flatdiesel example

The full example from the spec: `flow.kdl` and `catalog.kdl` compile to
`flow.json`. The engine refuses this `flow.json` for now because it uses
`scatter`, and a dispatch message has no field that tells the service which
element of the collection it works on. Use `examples/local-dev` to run the
engine.
