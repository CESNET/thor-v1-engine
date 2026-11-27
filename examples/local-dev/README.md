# Local end-to-end run

This runs SPEC Example 1 through the compiler and engine. The service catalog
declares two mock lexical classifiers; the flow waits for both and halts if
either score exceeds 0.9.

From the repository root, compile the catalog and flow, then start the local
Kafka and Dragonfly services:

```sh
uv sync
mkdir -p build/local-dev
uv run thor-kfc compile examples/local-dev/catalog.kdl examples/local-dev/flow.kdl \
    -o build/local-dev/flow.json
docker compose up -d --wait
uv run scripts/provision_kafka_topics.py --partitions 3 \
    --flow build/local-dev/flow.json --dead-letter-topic thor.dlq
```

Run the engine and mock services in separate terminals, then submit a domain:

```sh
# Terminal 1
uv run thor-engine build/local-dev --dead-letter-topic thor.dlq

# Terminal 2
uv run examples/kafka/mock_service.py build/local-dev/flow.json \
    --fact lex_score_1=0.95 --fact lex_score_2=0.25

# Terminal 3
uv run examples/kafka/enlist.py demo.example
```

All three consumers use the newly compiled artifact. The checked-in
`examples/local-dev/flow.json` is a legacy test fixture and is not used here.

The engine logs the verdict, publishes `domain.finish` on `thor.finish`, and
the domain document can be inspected in the store:

```sh
docker exec thor-dragonfly redis-cli GET thor:domain:demo.example
docker exec thor-kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic thor.finish --from-beginning
```

## Deploying a flow

The engine takes a directory of compiled artifacts, and every engine instance
should read the same one (a shared volume or a ConfigMap). To deploy, add the
new artifact and point `current.json` at it:

```sh
cp build/local-dev/flow.json /srv/thor/flows/<version>.json
ln -sfn <version>.json /srv/thor/flows/current.json
```

Instances notice the change within `--flows-refresh` seconds (10 by default).
New domains pin to the current flow; running domains finish on the version
they started with, so keep an old artifact until its domains are done. If a
domain's version is missing, the engine stops instead of losing its results
and continues once the artifact is back. A directory with a single artifact
needs no `current.json`.

## Running several instances

Start more engines with the same `--group-id`; Kafka splits the partitions
between them, so one domain is always handled by one engine at a time. An
engine without a partition stays idle, so create the topics with at least as
many partitions as engines you plan to run, and do not change the count while
domains are running. All instances must use the same flow directory, store
and topics.

## Notes

The engine refuses to start unless every topic exists with the same
partition count. `thor-engine --help` lists the settings; each one can also
be given as a `THOR_*` environment variable. Pass `--metrics-host 127.0.0.1`
to serve Prometheus metrics on port 9100.

A task whose artifact sets `timeout_ms` fails when its result does not arrive
in time. The engine sends the timeout as an error result to the service's
`thor.result.*` topic, so it needs write access there too. Artifacts without
`timeout_ms` never time out.

With `--dead-letter-topic`, a record the engine can never apply (a bug, a
malformed domain document) goes there with its error instead of stopping the
engine, and its domain waits until the record is replayed. More than 10 such
records a minute still stop the engine, as that points to a bug that hits
every record. Alert on `thor_kafka_events_total{direction="dead_lettered"}`
to catch the rest.

## Tests

```sh
uv run python -m unittest discover -s tests
```

Unit tests need nothing else. The store tests run against the compose stack
and are skipped when it is not up. The end-to-end test uses the real `thor.*`
topics, so it only runs with `THOR_TEST_E2E=1`, and only while no other engine
uses the same broker. `THOR_TEST_STORE_URL` and
`THOR_TEST_KAFKA_BOOTSTRAP_SERVERS` point the tests elsewhere.

Run `uv run pre-commit install` once to check every commit with ruff and
mypy. `uv run pre-commit run --all-files` checks the whole repository.
