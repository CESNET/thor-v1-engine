# THOR V1 live demo

A small, runnable demonstration of the boundary between the **service catalog**,
a **KFC flow**, and the **V1 engine**. The browser compiles the flow you give it;
the actual engine executes the resulting artifact over Kafka and stores the
facts in Dragonfly. The collectors and classifiers are deterministic mocks:
they never resolve or contact the domain.

## Run locally

You need Python 3.14+, [uv](https://docs.astral.sh/uv/), and a local Docker
daemon with Compose. From the repository root:

```sh
./examples/live-demo/run.sh
```

Open **http://127.0.0.1:8780**. Initial startup can take a minute. Ports **8780,
19092 and 16379** must be free. The demo binds to IPv4 loopback and uses a
fresh Compose project, broker and database, separate from the repo's default
stack. Ctrl-C tears down only the demo project and its disposable state.

## A short walkthrough

1. **Catalog:** inspect input facts, the services that produce them, output facts,
   and the typed arguments each mock accepts.
2. **Flow:** start from the built-in KFC source. Its first stage gathers synthetic
   DNS and registration facts and computes a lexical score. The gate can stop the run before
   the second stage, which gathers synthetic page facts and runs a contextual classifier.
3. **Compile:** see the graph built from the artifact, including dependencies,
   gate conditions and the artifact version. Invalid edits leave the last
   compiled artifact intact. Compile a valid edit before trying it in a run.
4. **Run:** use a reserved domain such as `demo.example`. With the lexical mock selected and a high score
   (0.95), the gate should halt and no second-stage dispatch should appear.
   Lower the score (0.25), and the second stage should run with the same flow.
   For a third example, change the gate threshold from 0.9 to 0.2 in KFC, recompile,
   and run again with the score still at 0.25 to show that the engine now uses the new graph.
5. **Inspect:** open a timeline event for its Kafka message or the final
   Dragonfly document for stored facts and node settlements. The graph reflects
   real events; a final decision from stored facts is not a fabricated Kafka
   event. “Exhausted” means the graph ran out of eligible work, not an engine
   failure.

Select a mock service to make that service report no result or stay silent
until the engine times it out. Each run gets a fresh key such as
`run-12345678.demo.example`; the engine intentionally ignores a second enlist
of the same domain.

## Try typed service arguments

In the KFC editor, change the DNS or page invocation and compile again:

```kdl
run demo_dns ipv6=#true
run demo_page page_title="Review fixture"
```

With a score of 0.25, the run reaches both collectors. Open the corresponding
`service.dispatch` entries to see the values in `data.args`, and the final
document to see `dns.addresses` switch to documentation IPv6 and `page.title`
change. This is the real argument path: catalog declaration/default → KFC
`run` override → compiled task → Kafka dispatch → collector. The compiler
rejects undeclared arguments and incorrect types; for example, `ipv6="true"`
is a string, not a KDL boolean. The fixtures do not make network requests.

## Scope

The editor is for the catalog and graph shapes supported by this example,
not a hosted KFC playground or a connection to a THOR deployment. It accepts
only synthetic `.example` names. No network lookups, real collector, production
credentials, or production endpoints are involved. The mock adapters consume
the same dispatch and publish the same result envelopes as V1 services.
A replacement would have to match the service name, required/produced facts
and envelope contract on an isolated broker.

## Verify the demo

In a second terminal, with the demo running in mock mode:

```sh
uv run --no-sync python examples/live-demo/smoke.py
```

The check uses the same local API as the browser and verifies both gate paths
using Kafka records and the final stored state.
