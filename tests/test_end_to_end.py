"""Transport, scheduler and fact store against a live Kafka and Dragonfly.

Runs only with THOR_TEST_E2E=1 and a reachable Kafka and Dragonfly
(`docker compose up -d --wait`). It uses the real thor.* topics, so do not
run it while another engine is using the same broker. Every run starts at the
current end of the topics, so records left over from earlier runs do not
interfere.
"""

from __future__ import annotations

import json
import os
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from engine_support import compile_local_demo
from store_support import create_test_adapter

from thor_engine.flow import Flow, FlowRegistry
from thor_engine.kafka_transport import (
    DISPATCH_TOPIC_PREFIX,
    ENLIST_TOPIC,
    FINISH_TOPIC,
    PARTITIONER,
    RESULT_TOPIC_PREFIX,
    Envelope,
    KafkaTransport,
    KafkaTransportConfig,
    utc_timestamp,
)
from thor_engine.scheduler import Scheduler

BOOTSTRAP = os.environ.get("THOR_TEST_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DEAD_LETTER_TOPIC = "thor.dlq"
TIMEOUT = 60.0


def _admin() -> AdminClient:
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "socket.timeout.ms": 3000, "log_level": 0})
    try:
        admin.list_topics(timeout=3)
    except KafkaException as exc:
        raise unittest.SkipTest(f"no Kafka at {BOOTSTRAP}") from exc
    return admin


def _ensure_topics(admin: AdminClient, topics: tuple[str, ...]) -> None:
    existing = admin.list_topics(timeout=10).topics
    partitions = len(existing[ENLIST_TOPIC].partitions) if ENLIST_TOPIC in existing else 3
    missing = [
        NewTopic(topic, num_partitions=1 if topic == DEAD_LETTER_TOPIC else partitions, replication_factor=1)
        for topic in topics
        if topic not in existing
    ]
    for future in admin.create_topics(missing).values() if missing else ():
        future.result(timeout=30)


def _end_offsets(topics: list[str]) -> list[TopicPartition]:
    probe = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"probe-{uuid.uuid4()}"})
    try:
        metadata = probe.list_topics(timeout=10)
        return [
            TopicPartition(
                topic, partition, probe.get_watermark_offsets(TopicPartition(topic, partition), timeout=10)[1]
            )
            for topic in topics
            for partition in metadata.topics[topic].partitions
        ]
    finally:
        probe.close()


def _reader(topics: list[str]) -> Consumer:
    consumer = Consumer(
        {"bootstrap.servers": BOOTSTRAP, "group.id": f"reader-{uuid.uuid4()}", "enable.auto.commit": False}
    )
    consumer.assign(_end_offsets(topics))
    return consumer


class Services(threading.Thread):
    """Answers dispatches: domains containing 'bad' score 0.95, others 0.1."""

    def __init__(self, flow: Flow) -> None:
        super().__init__(daemon=True)
        self._flow = flow
        self._stopping = threading.Event()
        self._consumer = _reader([f"{DISPATCH_TOPIC_PREFIX}{service}" for service in sorted(flow.services)])
        self._producer = Producer({"bootstrap.servers": BOOTSTRAP, "partitioner": PARTITIONER})

    def run(self) -> None:
        while not self._stopping.is_set():
            message = self._consumer.poll(0.2)
            if message is None or message.error() is not None:
                continue
            dispatch = Envelope.from_json_bytes(message.value())
            node = self._flow.nodes[dispatch.data["node_id"]]
            score = 0.95 if "bad" in dispatch.domain else 0.1
            result = Envelope(
                type="service.result",
                schema_version=1,
                correlation_id=dispatch.correlation_id,
                domain=dispatch.domain,
                occurred_at=utc_timestamp(),
                data={
                    "node_id": node.id,
                    "service": node.service,
                    "outcome": "success",
                    "facts": dict.fromkeys(node.produces, score),
                    "error": None,
                    "attempts": 1,
                },
            )
            self._producer.produce(
                f"{RESULT_TOPIC_PREFIX}{node.service}",
                key=dispatch.domain.encode(),
                value=result.to_json_bytes(),
            )
            self._producer.flush(10)

    def stop(self) -> None:
        self._stopping.set()
        self.join(timeout=10)
        self._consumer.close()


@unittest.skipUnless(os.environ.get("THOR_TEST_E2E") == "1", "set THOR_TEST_E2E=1 to run")
class EndToEndTests(unittest.TestCase):
    def setUp(self) -> None:
        admin = _admin()
        self.store = create_test_adapter()
        self.addCleanup(self.store.close)
        with tempfile.TemporaryDirectory() as directory:
            self.flow = Flow.load(compile_local_demo(Path(directory)))
        group = f"thor-e2e-{uuid.uuid4()}"
        self.transport = KafkaTransport(
            KafkaTransportConfig(
                bootstrap_servers=BOOTSTRAP,
                group_id=group,
                service_names=tuple(sorted(self.flow.services)),
                dead_letter_topic=DEAD_LETTER_TOPIC,
                poll_timeout_seconds=0.2,
            )
        )
        _ensure_topics(admin, self.transport.required_topics)
        self._start_group_at_end(group)
        self.finishes = _reader([FINISH_TOPIC])
        self.dead_letters = _reader([DEAD_LETTER_TOPIC])
        self.addCleanup(self.finishes.close)
        self.addCleanup(self.dead_letters.close)

        services = Services(self.flow)
        services.start()
        self.addCleanup(services.stop)

        stop = threading.Event()
        scheduler = Scheduler(FlowRegistry.of([self.flow]), self.store, self.transport)
        engine = threading.Thread(target=self.transport.run, args=(scheduler.handle, stop.is_set), daemon=True)
        engine.start()
        self.addCleanup(self.transport.close)
        self.addCleanup(engine.join, 10)
        self.addCleanup(stop.set)

    def _start_group_at_end(self, group: str) -> None:
        committer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": group})
        committer.commit(offsets=_end_offsets(list(self.transport.input_topics)), asynchronous=False)
        committer.close()

    def test_domains_reach_their_verdicts_and_invalid_records_are_dead_lettered(self) -> None:
        run = uuid.uuid4().hex[:8]
        domains = {f"bad-{run}.example": "halted", f"good-{run}.example": "exhausted"}
        producer = Producer({"bootstrap.servers": BOOTSTRAP, "partitioner": PARTITIONER})
        for domain in domains:
            enlist = Envelope(
                type="domain.enlist",
                schema_version=1,
                correlation_id=str(uuid.uuid4()),
                domain=domain,
                occurred_at=utc_timestamp(),
                data={"origin": "test:e2e", "args": {}},
            )
            producer.produce(ENLIST_TOPIC, key=domain.encode(), value=enlist.to_json_bytes())
        producer.produce(ENLIST_TOPIC, key=b"broken.example", value=b"{not json")
        self.assertEqual(producer.flush(10), 0)

        finished = self._collect(self.finishes, len(domains))
        dead = self._collect(self.dead_letters, 1)

        self.assertEqual({domain: data["state"] for domain, data in finished.items()}, domains)
        bad = self.store.get_domain_document(f"bad-{run}.example")
        self.assertEqual(bad["verdict_gate"], "gate:lex-way-too-sus")
        self.assertEqual(finished[f"bad-{run}.example"]["store_key"], f"thor:domain:bad-{run}.example")
        good = self.store.get_domain_document(f"good-{run}.example")
        self.assertTrue(good["gate-pass:lex-way-too-sus"])
        self.assertEqual(json.loads(next(iter(dead.values())))["source"]["topic"], ENLIST_TOPIC)

    def _collect(self, consumer: Consumer, expected: int) -> dict:
        found: dict = {}
        deadline = time.monotonic() + TIMEOUT
        while len(found) < expected and time.monotonic() < deadline:
            message = consumer.poll(0.2)
            if message is None or message.error() is not None:
                continue
            if message.topic() == FINISH_TOPIC:
                envelope = Envelope.from_json_bytes(message.value())
                found[envelope.domain] = dict(envelope.data)
            else:
                found[message.offset()] = message.value()
        self.assertEqual(len(found), expected, f"timed out after {TIMEOUT}s")
        return found


if __name__ == "__main__":
    unittest.main()
