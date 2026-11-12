"""Create/check the THOR topics with a common partition count."""

from __future__ import annotations

import argparse
import os
import re

from confluent_kafka.admin import AdminClient, NewTopic


DEFAULT_SERVICES = ("lex_clf_1", "lex_clf_2")
SERVICE_NAME = re.compile(r"^[A-Za-z0-9._-]+$")


def topic_names(services: list[str]) -> list[str]:
    if not services:
        raise ValueError("provide at least one service name")
    if len(set(services)) != len(services):
        raise ValueError("service names must not be repeated")
    for service in services:
        if service in {".", ".."} or SERVICE_NAME.fullmatch(service) is None:
            raise ValueError(f"invalid service name: {service!r}")
    return sorted(
        {"thor.enlist", "thor.finish"}
        | {f"thor.dispatch.{service}" for service in services}
        | {f"thor.result.{service}" for service in services}
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("THOR_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument("--partitions", type=int, required=True)
    parser.add_argument("--replication-factor", type=int, default=1)
    parser.add_argument("--service", action="append", dest="services")
    args = parser.parse_args()
    if args.partitions < 1 or args.replication_factor < 1:
        parser.error("partitions and replication-factor must be positive")

    services = args.services or list(DEFAULT_SERVICES)
    topics = topic_names(services)
    admin = AdminClient({"bootstrap.servers": args.bootstrap_servers})
    metadata = admin.list_topics(timeout=15)
    missing = [topic for topic in topics if topic not in metadata.topics]
    if missing:
        futures = admin.create_topics(
            [
                NewTopic(
                    topic,
                    num_partitions=args.partitions,
                    replication_factor=args.replication_factor,
                )
                for topic in missing
            ],
            request_timeout=30,
        )
        for topic, future in futures.items():
            future.result(timeout=30)

    metadata = admin.list_topics(timeout=15)
    counts: dict[str, int] = {}
    for topic in topics:
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            raise RuntimeError(f"could not read topic metadata for {topic}")
        counts[topic] = len(topic_metadata.partitions)
    mismatched = {topic: count for topic, count in counts.items() if count != args.partitions}
    if mismatched:
        rendered = ", ".join(f"{topic}={count}" for topic, count in mismatched.items())
        raise RuntimeError(
            f"all THOR topics must have {args.partitions} partitions; mismatches: {rendered}"
        )
    print(f"Verified {len(topics)} THOR topics with {args.partitions} partitions each")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
