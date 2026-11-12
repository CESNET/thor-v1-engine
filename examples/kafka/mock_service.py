"""Mock lex_clf_1/2 services for exercising the THOR Kafka message loop."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition


BOOTSTRAP_SERVERS = os.getenv("THOR_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SERVICES = ("lex_clf_1", "lex_clf_2")
BATCH_SIZE = 64


def _utc_now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def _result_for(dispatch: dict[str, Any]) -> dict[str, Any]:
    data = dispatch["data"]
    service = data["service"]
    score = 0.95 if service == "lex_clf_1" else 0.25
    return {
        "id": f"{dispatch.get('id', data['node_id'])}-result",
        "type": "service.result",
        "schema_version": 1,
        "correlation_id": dispatch["correlation_id"],
        "domain": dispatch["domain"],
        "occurred_at": _utc_now(),
        "data": {
            "node_id": data["node_id"],
            "service": service,
            "outcome": "success",
            "facts": {service.replace("clf", "score"): score},
            "error": None,
            "attempts": 1,
        },
    }


def main() -> None:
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
            "partitioner": "murmur2_random",
            "enable.idempotence": True,
        }
    )
    delivery_errors: list[str] = []

    def on_delivery(error: Any, message: Any) -> None:
        if error is not None:
            delivery_errors.append(f"{message.topic()} delivery failed: {error}")

    consumer.subscribe([f"thor.dispatch.{service}" for service in SERVICES])
    print("Mock services listening on thor.dispatch.lex_clf_1/2")

    try:
        while True:
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
            dispatches = []
            for message in messages:
                if message is None:
                    continue
                if message.error() is not None:
                    if message.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    raise RuntimeError(f"Kafka consume failed: {message.error()}")

                dispatch = json.loads(message.value().decode("utf-8"))
                if dispatch.get("type") != "service.dispatch":
                    raise ValueError("mock service received a non-dispatch message")
                domain = dispatch["domain"]
                if message.key() != domain.encode("utf-8"):
                    raise ValueError("dispatch Kafka key does not match envelope domain")
                headers = message.headers() or []
                correlation_headers = [
                    value for key, value in headers if key == "correlation_id"
                ]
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
                result = _result_for(dispatch)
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

            highest_offsets = {}
            for message, _dispatch in dispatches:
                key = (message.topic(), message.partition())
                highest_offsets[key] = message.offset() + 1
            offsets = [
                TopicPartition(topic, partition, offset)
                for (topic, partition), offset in highest_offsets.items()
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
