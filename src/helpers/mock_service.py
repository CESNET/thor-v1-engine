import json

from kafka import KafkaConsumer, KafkaProducer


KAFKA_SERVER = "localhost:9092"
DISPATCH_TOPICS = (
    "thor.dispatch.lex_clf_1",
    "thor.dispatch.lex_clf_2",
)


consumer = KafkaConsumer(
    *DISPATCH_TOPICS,
    bootstrap_servers=KAFKA_SERVER,
    group_id="thor-mock-services",
    auto_offset_reset="latest",
    enable_auto_commit=True,
)
producer = KafkaProducer(bootstrap_servers=KAFKA_SERVER)


def main() -> None:
    print("Mock services are listening for dispatches. Press Ctrl+C to stop.")
    try:
        for message in consumer:
            dispatch = json.loads(message.value.decode("utf-8"))
            service = dispatch["data"]["service"]
            score = 0.95 if service == "lex_clf_1" else 0.25

            result = {
                "id": f"{dispatch.get('id', dispatch['data']['node_id'])}-result",
                "type": "service.result",
                "schema_version": 1,
                "correlation_id": dispatch["correlation_id"],
                "domain": dispatch["domain"],
                "occurred_at": dispatch["occurred_at"],
                "data": {
                    "node_id": dispatch["data"]["node_id"],
                    "service": service,
                    "outcome": "success",
                    "facts": {service.replace("clf", "score"): score},
                    "error": None,
                    "attempts": 1,
                },
            }

            topic = f"thor.result.{service}"
            producer.send(
                topic,
                key=result["domain"].encode("utf-8"),
                value=json.dumps(result).encode("utf-8"),
            )
            producer.flush()
            print(f"Returned result for {service}: {score}")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()
