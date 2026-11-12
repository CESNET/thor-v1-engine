"""Send one V1 domain.enlist message to the local THOR Kafka topology."""

from __future__ import annotations

import json
import os
import sys
import uuid
from datetime import UTC, datetime

from confluent_kafka import Producer


def main() -> int:
    if len(sys.argv) != 2:
        print(f"usage: {sys.argv[0]} DOMAIN", file=sys.stderr)
        return 2

    domain = sys.argv[1]
    now = datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")
    envelope = {
        "id": str(uuid.uuid4()),
        "type": "domain.enlist",
        "schema_version": 1,
        "correlation_id": str(uuid.uuid4()),
        "domain": domain,
        "occurred_at": now,
        "data": {"origin": "feed:manual", "args": {}},
    }
    producer = Producer(
        {
            "bootstrap.servers": os.getenv(
                "THOR_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
            ),
            "partitioner": "murmur2_random",
        }
    )
    producer.produce(
        "thor.enlist",
        key=domain.encode("utf-8"),
        value=json.dumps(envelope, ensure_ascii=False, allow_nan=False).encode("utf-8"),
        headers=[("correlation_id", envelope["correlation_id"].encode("utf-8"))],
    )
    pending = producer.flush(30)
    if pending:
        raise RuntimeError(f"{pending} Kafka record(s) were not delivered")
    print(f"Enlisted {domain} ({envelope['correlation_id']})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
