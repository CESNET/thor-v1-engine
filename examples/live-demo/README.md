# THOR V1 live demo

Follow one synthetic domain through the real engine, Kafka and Dragonfly.
The lexical service is a **mock**: it never resolves or contacts the domain.
You can make it return a score, report no result, or let the real engine time
it out. The screen only advances on Kafka records and the final fact document,
not on a recording or a frontend timer.

## Run locally

You need Python 3.14+, [uv](https://docs.astral.sh/uv/), and a local Docker
daemon with Compose. From the repository root:

```sh
./examples/live-demo/run.sh
```

Open **http://127.0.0.1:8780**. Initial startup can take a minute. Try:

| Scenario | What to look for |
| --- | --- |
| Returns a score, 0.95 | Collector result arrives and the gate halts the flow. |
| Returns a score, 0.25 | The same gate lets the flow through; it finishes exhausted. |
| No result | The mock publishes `skip`. No score is stored. |
| Timeout | The mock stays silent. The engine's four-second deadline generates an error result with code `timeout`. |

Expand an event to see its message, or open the final Dragonfly document to
see the stored facts and node settlements. The timeline groups records in
flow order; the displayed timestamps come from the messages. Each run gets
a fresh key such as `run-12345678.demo.example` because the engine intentionally
ignores a second enlist of the same domain.

The launcher compiles the KDL on every start. It uses a fresh Compose project
with no persistent state and stops only that project on Ctrl-C. It does not
use the repo's default Compose project or environment variables that point at
another Kafka or Dragonfly. All demo ports bind to IPv4 loopback; **8780, 19092
and 16379** must be free. Do not bind the demo to a shared network. The examples
do not initiate any network connection to the domains typed into the UI.

## Adapter boundary

The mock is not part of the engine. It consumes `thor.dispatch.demo_lexical`
and publishes `thor.result.demo_lexical` under the V1 message contract. A
compatible adapter can take its place on the **isolated** demo broker:
`./examples/live-demo/run.sh --no-mock` switches off the mock and its scenario
controls. An adapter needs the catalog's service name and fact shape (in this
example, numeric `lex_score`), preserves the Kafka key/domain, correlation ID,
node ID, index path and flow version, and publishes a contract-compatible
outcome. For a different service, make a matching demo catalog and flow;
the example is not a generic graph editor. No real collector is bundled,
and the example is restricted to reserved `.example` names.

## Verify the demo

In a second terminal, with the demo running in mock mode:

```sh
uv run --no-sync python examples/live-demo/smoke.py
```

This submits the four cases above through the same HTTP API as the UI and
checks the four Kafka messages plus the fact document for each. It does not
contact the submitted domain or query any deployment.
