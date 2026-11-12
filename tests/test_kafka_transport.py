from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from thor_engine.kafka_transport import (  # noqa: E402
    Envelope,
    KafkaContractError,
    KafkaTransport,
    KafkaTransportConfig,
)


def enlist_envelope() -> Envelope:
    return Envelope(
        type="domain.enlist",
        schema_version=1,
        correlation_id="corr-123",
        domain="example.com",
        occurred_at="2026-08-19T09:30:00Z",
        data={"origin": "feed:test", "args": {}},
    )


def result_envelope() -> Envelope:
    return Envelope(
        type="service.result",
        schema_version=1,
        correlation_id="corr-123",
        domain="example.com",
        occurred_at="2026-08-19T09:30:01Z",
        data={
            "node_id": "task:lex",
            "service": "lex",
            "outcome": "success",
            "facts": {"lex_score": 0.9},
            "error": None,
            "attempts": 1,
        },
    )


def dispatch_envelope() -> Envelope:
    return Envelope(
        type="service.dispatch",
        schema_version=1,
        correlation_id="corr-123",
        domain="example.com",
        occurred_at="2026-08-19T09:30:02Z",
        data={
            "node_id": "task:next",
            "service": "lex",
            "flow_version": "flow-1",
            "args": {},
            "facts": {"dn": "example.com"},
        },
    )


class EnvelopeTests(unittest.TestCase):
    def test_json_round_trip_preserves_contract_fields(self) -> None:
        original = enlist_envelope()

        decoded = Envelope.from_json_bytes(original.to_json_bytes())

        self.assertEqual(decoded, original)

    def test_rejects_unsupported_schema_version(self) -> None:
        payload = json.dumps(
            {
                **enlist_envelope().as_dict(),
                "schema_version": 2,
            }
        ).encode("utf-8")

        with self.assertRaisesRegex(KafkaContractError, "supports V1"):
            Envelope.from_json_bytes(payload)

    def test_rejects_non_utc_event_timestamp(self) -> None:
        payload = {
            **enlist_envelope().as_dict(),
            "occurred_at": "2026-08-19T11:30:00+02:00",
        }

        with self.assertRaisesRegex(KafkaContractError, "UTC timestamp"):
            Envelope.from_json_bytes(json.dumps(payload).encode("utf-8"))


class KafkaTransportTests(unittest.TestCase):
    def setUp(self) -> None:
        self.producer = Mock()
        self.consumer = Mock()
        self.producer.list_topics.return_value = self.metadata(partition_count=3)
        self.consumer.commit.return_value = []
        self.producer.flush.return_value = 0

        self.producer_patcher = patch(
            "thor_engine.kafka_transport.Producer", return_value=self.producer
        )
        self.consumer_patcher = patch(
            "thor_engine.kafka_transport.Consumer", return_value=self.consumer
        )
        self.producer_patcher.start()
        self.consumer_patcher.start()
        self.addCleanup(self.producer_patcher.stop)
        self.addCleanup(self.consumer_patcher.stop)

        self.transport = KafkaTransport(
            KafkaTransportConfig(
                bootstrap_servers="localhost:9092",
                group_id="thor-tests",
                service_names=("lex",),
            )
        )

    @staticmethod
    def metadata(partition_count: int) -> SimpleNamespace:
        names = (
            "thor.enlist",
            "thor.result.lex",
            "thor.dispatch.lex",
            "thor.finish",
        )
        topics = {
            name: SimpleNamespace(
                error=None,
                partitions={index: object() for index in range(partition_count)},
            )
            for name in names
        }
        return SimpleNamespace(topics=topics)

    @staticmethod
    def message(envelope: Envelope, *, key: bytes | None = None) -> Mock:
        message = Mock()
        message.error.return_value = None
        message.value.return_value = envelope.to_json_bytes()
        message.key.return_value = key if key is not None else envelope.domain.encode("utf-8")
        message.topic.return_value = "thor.result.lex"
        message.partition.return_value = 1
        message.offset.return_value = 42
        return message

    def test_subscribes_to_enlist_and_configured_result_topics(self) -> None:
        self.transport.start()

        self.consumer.subscribe.assert_called_once_with(
            ["thor.enlist", "thor.result.lex"]
        )

    def test_start_rejects_topics_with_different_partition_counts(self) -> None:
        metadata = self.metadata(partition_count=3)
        metadata.topics["thor.result.lex"].partitions = {0: object(), 1: object()}
        self.producer.list_topics.return_value = metadata

        with self.assertRaisesRegex(RuntimeError, "same partition count"):
            self.transport.start()

        self.consumer.subscribe.assert_not_called()

    def test_dispatch_uses_service_topic_and_domain_record_key(self) -> None:
        envelope = dispatch_envelope()

        self.transport.publish_dispatch(envelope)

        self.producer.produce.assert_called_once()
        call = self.producer.produce.call_args.kwargs
        self.assertEqual(call["topic"], "thor.dispatch.lex")
        self.assertEqual(call["key"], b"example.com")
        self.assertEqual(json.loads(call["value"]), envelope.as_dict())

    def test_flush_and_handler_complete_before_offset_commit(self) -> None:
        events: list[str] = []
        self.transport.start()
        self.consumer.poll.return_value = self.message(result_envelope())
        self.producer.flush.side_effect = lambda _timeout: events.append("flush") or 0
        self.consumer.commit.side_effect = (
            lambda **_kwargs: events.append("commit") or []
        )

        def handler(_record: object) -> None:
            events.append("handler")
            self.transport.publish_dispatch(dispatch_envelope())

        self.assertTrue(self.transport.process_one(handler))

        self.assertEqual(events, ["handler", "flush", "commit"])
        self.consumer.commit.assert_called_once_with(
            message=self.consumer.poll.return_value,
            asynchronous=False,
        )

    def test_invalid_record_key_is_not_committed_and_transport_stops(self) -> None:
        self.transport.start()
        self.consumer.poll.return_value = self.message(
            result_envelope(), key=b"another-domain.com"
        )

        with self.assertRaisesRegex(KafkaContractError, "does not match"):
            self.transport.process_one(Mock())

        self.consumer.commit.assert_not_called()
        with self.assertRaisesRegex(RuntimeError, "recreate it to replay"):
            self.transport.process_one(Mock())
        self.consumer.poll.assert_called_once()

    def test_invalid_record_is_dead_lettered_and_committed_when_enabled(self) -> None:
        metadata = self.metadata(partition_count=3)
        metadata.topics["thor.dlq"] = SimpleNamespace(
            error=None, partitions={0: object()}
        )
        self.producer.list_topics.return_value = metadata
        transport = KafkaTransport(
            KafkaTransportConfig(
                bootstrap_servers="localhost:9092",
                group_id="thor-tests",
                service_names=("lex",),
                dead_letter_topic="thor.dlq",
            )
        )
        message = self.message(result_envelope(), key=b"another-domain.com")
        message.headers.return_value = []
        self.consumer.poll.return_value = message

        self.assertTrue(transport.process_one(Mock()))

        call = self.producer.produce.call_args.kwargs
        self.assertEqual(call["topic"], "thor.dlq")
        self.assertEqual(json.loads(call["value"])["source"]["offset"], 42)
        self.consumer.commit.assert_called_once_with(message=message, asynchronous=False)

    def test_record_exposes_stable_broker_idempotency_key(self) -> None:
        self.transport.start()
        self.consumer.poll.return_value = self.message(result_envelope())
        keys: list[str] = []

        self.transport.process_one(lambda record: keys.append(record.idempotency_key))

        self.assertEqual(keys, ["kafka:thor.result.lex:1:42"])

    def test_output_delivery_failure_does_not_commit_input(self) -> None:
        self.transport.start()
        self.consumer.poll.return_value = self.message(result_envelope())
        self.producer.flush.return_value = 1

        with self.assertRaisesRegex(RuntimeError, "remain undelivered"):
            self.transport.process_one(lambda _record: self.transport.publish_dispatch(dispatch_envelope()))

        self.consumer.commit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
