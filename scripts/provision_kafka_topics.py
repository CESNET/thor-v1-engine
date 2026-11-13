"""Create/check the THOR topics with a common partition count.

Services come from compiled flows (--flow) and/or explicit --service names.
"""

from __future__ import annotations

import argparse
import os
import re
from pathlib import Path

from confluent_kafka.admin import AdminClient, NewTopic

from thor_engine.flow import Flow
from thor_engine.kafka_transport import (
    DISPATCH_TOPIC_PREFIX,
    ENLIST_TOPIC,
    FINISH_TOPIC,
    RESULT_TOPIC_PREFIX,
)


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
        {ENLIST_TOPIC, FINISH_TOPIC}
        | {f"{DISPATCH_TOPIC_PREFIX}{service}" for service in services}
        | {f"{RESULT_TOPIC_PREFIX}{service}" for service in services}
    )


def create_missing(admin: AdminClient, topics: dict[str, int], replication_factor: int) -> None:
    existing = admin.list_topics(timeout=15).topics
    missing = [
        NewTopic(topic, num_partitions=partitions, replication_factor=replication_factor)
        for topic, partitions in topics.items()
        if topic not in existing
    ]
    if missing:
        for future in admin.create_topics(missing, request_timeout=30).values():
            future.result(timeout=30)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("THOR_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument("--partitions", type=int, required=True)
    parser.add_argument("--replication-factor", type=int, default=1)
    parser.add_argument("--flow", action="append", type=Path, default=[], help="compiled flow.json")
    parser.add_argument("--service", action="append", dest="services", default=[])
    parser.add_argument("--dead-letter-topic", help="also create this single-partition topic")
    args = parser.parse_args()
    if args.partitions < 1 or args.replication_factor < 1:
        parser.error("partitions and replication-factor must be positive")

    services = sorted(set(args.services).union(*(Flow.load(path).services for path in args.flow)))
    if not services:
        parser.error("pass --flow or --service")
    topics = topic_names(services)
    admin = AdminClient({"bootstrap.servers": args.bootstrap_servers})
    create_missing(admin, dict.fromkeys(topics, args.partitions), args.replication_factor)
    if args.dead_letter_topic:
        create_missing(admin, {args.dead_letter_topic: 1}, args.replication_factor)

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
