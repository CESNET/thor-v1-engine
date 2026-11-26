"""Mock services for exercising the THOR Kafka message loop.

Answers every dispatch of a compiled flow with a successful result. Each fact
the dispatched node produces gets its --fact value, or 0.5 by default:

    python examples/kafka/mock_service.py examples/local-dev/flow.json \
        --fact lex_score_1=0.95 --fact lex_score_2=0.25
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any, cast

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

from thor_engine.flow import Flow
from thor_engine.kafka_transport import PARTITIONER, utc_timestamp

BOOTSTRAP_SERVERS = os.getenv("THOR_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
BATCH_SIZE = 64
DEFAULT_FACT_VALUE = 0.5


def _fact(text: str) -> tuple[str, Any]:
    name, _, raw = text.partition("=")
    try:
        return name, json.loads(raw)
    except json.JSONDecodeError:
        return name, raw


def _result_for(dispatch: dict[str, Any], flow: Flow, values: dict[str, Any]) -> dict[str, Any]:
    data = dispatch["data"]
    service = data["service"]
    node = flow.nodes.get(data["node_id"])
    produces = node.produces if node is not None else ()
    return {
        "id": f"{dispatch.get('id', data['node_id'])}-result",
        "type": "service.result",
        "schema_version": 1,
        "correlation_id": dispatch["correlation_id"],
        "domain": dispatch["domain"],
        "occurred_at": utc_timestamp(),
        "data": {
            "node_id": data["node_id"],
            "index_path": data["index_path"],
            "flow_version": data["flow_version"],
            "service": service,
            "outcome": "success",
            "facts": {name: values.get(name, DEFAULT_FACT_VALUE) for name in produces},
            "error": None,
            "attempts": 1,
        },
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Answer THOR dispatches with canned results.")
    parser.add_argument("flow", type=Path, nargs="?", default=Path("examples/local-dev/flow.json"))
    parser.add_argument("--fact", type=_fact, action="append", default=[], metavar="NAME=VALUE")
    args = parser.parse_args()
    flow = Flow.load(args.flow)
    values = dict(args.fact)
    services = sorted(flow.services)

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": "thor-mock-services",
            # New service groups can replay dispatches already in Kafka.
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "partitioner": PARTITIONER,
            "enable.idempotence": True,
        }
    )
    delivery_errors: list[str] = []

    def on_delivery(error: Any, message: Any) -> None:
        if error is not None:
            delivery_errors.append(f"{message.topic()} delivery failed: {error}")

    consumer.subscribe([f"thor.dispatch.{service}" for service in services])
    print(f"Mock services listening for {', '.join(services)}", flush=True)

    try:
        while True:
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
            dispatches = []
            for message in messages:
                if message is None:
                    continue
                error = message.error()
                if error is not None:
                    if error.code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(f"Kafka consume failed: {error}")

                dispatch = json.loads((message.value() or b"").decode("utf-8"))
                if dispatch.get("type") != "service.dispatch":
                    raise ValueError("mock service received a non-dispatch message")
                domain = dispatch["domain"]
                if message.key() != domain.encode("utf-8"):
                    raise ValueError("dispatch Kafka key does not match envelope domain")
                headers = cast(list[tuple[str, bytes]], message.headers() or [])
                correlation_headers = [value for key, value in headers if key == "correlation_id"]
                if correlation_headers and (
                    len(correlation_headers) != 1
                    or correlation_headers[0] != dispatch["correlation_id"].encode("utf-8")
                ):
                    raise ValueError("dispatch correlation_id header does not match envelope")
                dispatches.append((message, dispatch))

            if not dispatches:
                continue

            # Publish a batch, wait for every result acknowledgement, then
            # commit only the highest consumed offset for each input partition.
            for _message, dispatch in dispatches:
                result = _result_for(dispatch, flow, values)
                service = result["data"]["service"]
                producer.produce(
                    f"thor.result.{service}",
                    key=result["domain"].encode("utf-8"),
                    value=json.dumps(result, ensure_ascii=False, allow_nan=False).encode("utf-8"),
                    headers=[("correlation_id", result["correlation_id"].encode("utf-8"))],
                    on_delivery=on_delivery,
                )
            if producer.flush(30) or delivery_errors:
                errors = "; ".join(delivery_errors) or "delivery timed out"
                delivery_errors.clear()
                raise RuntimeError(f"mock service results were not delivered: {errors}")

            highest_offsets: dict[tuple[str, int], int] = {}
            for message, _dispatch in dispatches:
                key = (cast(str, message.topic()), cast(int, message.partition()))
                highest_offsets[key] = cast(int, message.offset()) + 1
            offsets = [
                TopicPartition(topic, partition, offset) for (topic, partition), offset in highest_offsets.items()
            ]
            committed = consumer.commit(offsets=offsets, asynchronous=False)
            if any(partition.error is not None for partition in committed or ()):
                raise RuntimeError("mock service could not commit dispatch offsets")
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(30)
        consumer.close()


if __name__ == "__main__":
    main()
