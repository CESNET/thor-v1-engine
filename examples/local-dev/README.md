# Local end-to-end run

`flow.json` is a two-classifier flow with one gate: the domain is halted when
either lexical score exceeds 0.9. It is small enough to follow a single
domain through Kafka, the engine and the fact store.

```sh
uv sync
docker compose up -d --wait

uv run scripts/provision_kafka_topics.py --partitions 3 \
    --flow examples/local-dev/flow.json --dead-letter-topic thor.dlq

uv run thor-engine examples/local-dev --dead-letter-topic thor.dlq
uv run examples/kafka/mock_service.py examples/local-dev/flow.json \
    --fact lex_score_1=0.95 --fact lex_score_2=0.25
uv run examples/kafka/enlist.py suspicious-login.com
```

The engine logs the verdict, publishes `domain.finish` on `thor.finish`, and
the domain document can be inspected in the store:

```sh
docker exec thor-dragonfly redis-cli GET thor:domain:suspicious-login.com
docker exec thor-kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic thor.finish --from-beginning
```

## Deploying a flow

The engine takes a directory of compiled artifacts, and every engine instance
should read the same one (a shared volume or a ConfigMap). To deploy, add the
new artifact and point `current.json` at it:

```sh
cp flow.json /srv/thor/flows/<version>.json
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
