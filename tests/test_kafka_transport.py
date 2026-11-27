from __future__ import annotations

import json
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from thor_engine.kafka_transport import (
    Envelope,
    KafkaContractError,
    KafkaTransport,
    KafkaTransportConfig,
    PoisonRecordError,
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
            "index_path": [],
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

    def test_rejects_values_the_store_or_kafka_cannot_carry(self) -> None:
        envelope = json.dumps(enlist_envelope().as_dict()).encode()
        payloads = {
            "out of range number": envelope.replace(b'"args": {}', b'"args": {"x": 1e999}'),
            "lone surrogate value": envelope.replace(b'"feed:test"', b'"\\ud800"'),
            "lone surrogate key": envelope.replace(b'"args": {}', b'"args": {"\\udfff": 1}'),
            "too deep": envelope.replace(b'"args": {}', b'"args": {"a": ' + b"[" * 70 + b"]" * 70 + b"}"),
            "recursion": envelope.replace(b'"args": {}', b'"args": {"a": ' + b"[" * 100_000 + b"]" * 100_000 + b"}"),
        }
        for case, payload in payloads.items():
            with self.subTest(case), self.assertRaises(KafkaContractError):
                Envelope.from_json_bytes(payload)

    def test_rejects_a_malformed_index_path(self) -> None:
        for envelope, index_path in (
            (dispatch_envelope(), None),
            (result_envelope(), [-1]),
            (result_envelope(), [True]),
        ):
            payload = envelope.as_dict()
            payload["data"] = {**payload["data"], "index_path": index_path}
            with (
                self.subTest(type=envelope.type, index_path=index_path),
                self.assertRaisesRegex(KafkaContractError, "index_path"),
            ):
                Envelope.from_json_bytes(json.dumps(payload).encode())

    def test_rejects_non_utc_event_timestamp(self) -> None:
        payload = {
            **enlist_envelope().as_dict(),
            "occurred_at": "2026-08-19T11:30:00+02:00",
        }

        with self.assertRaisesRegex(KafkaContractError, "UTC timestamp"):
            Envelope.from_json_bytes(json.dumps(payload).encode("utf-8"))

    def test_rejects_a_timeout_deadline_that_is_not_a_utc_timestamp(self) -> None:
        payload = result_envelope().as_dict()
        payload["data"] = {**payload["data"], "deadline": "in five seconds"}

        with self.assertRaisesRegex(KafkaContractError, "data.deadline"):
            Envelope.from_json_bytes(json.dumps(payload).encode("utf-8"))


class TransportTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.producer = Mock()
        self.consumer = Mock()
        self.producer.list_topics.return_value = self.metadata(partition_count=3)
        self.consumer.commit.return_value = []
        self.producer.flush.return_value = 0

        self.producer_patcher = patch("thor_engine.kafka_transport.Producer", return_value=self.producer)
        self.consumer_patcher = patch("thor_engine.kafka_transport.Consumer", return_value=self.consumer)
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
    def message(envelope: Envelope, *, key: bytes | None = None, partition: int = 1, offset: int = 42) -> Mock:
        message = Mock()
        message.error.return_value = None
        message.value.return_value = envelope.to_json_bytes()
        message.key.return_value = key if key is not None else envelope.domain.encode("utf-8")
        message.headers.return_value = []
        message.topic.return_value = "thor.result.lex"
        message.partition.return_value = partition
        message.offset.return_value = offset
        return message

    def transport_with_dead_letters(self) -> KafkaTransport:
        metadata = self.metadata(partition_count=3)
        metadata.topics["thor.dlq"] = SimpleNamespace(error=None, partitions={0: object()})
        self.producer.list_topics.return_value = metadata
        return KafkaTransport(
            KafkaTransportConfig(
                bootstrap_servers="localhost:9092",
                group_id="thor-tests",
                service_names=("lex",),
                dead_letter_topic="thor.dlq",
            )
        )

    def committed_offsets(self) -> list[tuple[str, int, int]]:
        self.consumer.commit.assert_called_once()
        call = self.consumer.commit.call_args.kwargs
        self.assertFalse(call["asynchronous"])
        return [(tp.topic, tp.partition, tp.offset) for tp in call["offsets"]]


class KafkaTransportTests(TransportTestCase):
    def test_subscribes_to_enlist_and_configured_result_topics(self) -> None:
        self.transport.start()

        self.consumer.subscribe.assert_called_once_with(["thor.enlist", "thor.result.lex"])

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

        def flush(_timeout: float) -> int:
            events.append("flush")
            return 0

        def commit(**_kwargs: object) -> list[object]:
            events.append("commit")
            return []

        self.producer.flush.side_effect = flush
        self.consumer.commit.side_effect = commit

        def handler(_record: object) -> None:
            events.append("handler")
            self.transport.publish_dispatch(dispatch_envelope())

        self.assertTrue(self.transport.process_one(handler))

        self.assertEqual(events, ["handler", "flush", "commit"])
        self.assertEqual(self.committed_offsets(), [("thor.result.lex", 1, 43)])

    def test_invalid_record_key_is_not_committed_and_transport_stops(self) -> None:
        self.transport.start()
        self.consumer.poll.return_value = self.message(result_envelope(), key=b"another-domain.com")

        with self.assertRaisesRegex(KafkaContractError, "does not match"):
            self.transport.process_one(Mock())

        self.consumer.commit.assert_not_called()
        with self.assertRaisesRegex(RuntimeError, "recreate it to replay"):
            self.transport.process_one(Mock())
        self.consumer.poll.assert_called_once()

    def test_invalid_record_is_dead_lettered_and_committed_when_enabled(self) -> None:
        metadata = self.metadata(partition_count=3)
        metadata.topics["thor.dlq"] = SimpleNamespace(error=None, partitions={0: object()})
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
        self.assertEqual(self.committed_offsets(), [("thor.result.lex", 1, 43)])

    def test_poison_payload_goes_to_the_dead_letter_topic(self) -> None:
        transport = self.transport_with_dead_letters()
        message = self.message(result_envelope())
        message.value.return_value = b'{"a":' + b"[" * 100_000 + b"]" * 100_000 + b"}"
        self.consumer.poll.return_value = message
        handler = Mock()

        self.assertTrue(transport.process_one(handler))

        handler.assert_not_called()
        self.assertEqual(self.producer.produce.call_args.kwargs["topic"], "thor.dlq")

    def test_results_reach_the_handler_after_the_domain_finished_here(self) -> None:
        finish = Envelope(
            type="domain.finish",
            schema_version=1,
            correlation_id="corr-123",
            domain="example.com",
            occurred_at="2026-08-19T09:30:03Z",
            data={
                "state": "exhausted",
                "verdict": None,
                "verdict_threat": None,
                "verdict_gate": None,
                "flow_version": "flow-1",
                "finished_at": "2026-08-19T09:30:03Z",
                "store_key": "thor:domain:example.com",
            },
        )
        self.transport._on_delivery(None, Mock(), finish)
        self.consumer.poll.return_value = self.message(result_envelope())
        handler = Mock()

        self.transport.process_one(handler)

        handler.assert_called_once()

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


class TimeoutPublishingTests(TransportTestCase):
    def test_timeout_result_goes_to_the_service_result_topic(self) -> None:
        self.transport.publish_timeout(result_envelope())

        self.assertEqual(self.producer.produce.call_args.kwargs["topic"], "thor.result.lex")


class BatchProcessingTests(TransportTestCase):
    def queue(self, *messages: object) -> None:
        self.consumer.poll.return_value, *rest = messages
        self.consumer.consume.return_value = rest

    def test_batch_is_flushed_and_committed_once_at_the_highest_offsets(self) -> None:
        self.transport.start()
        self.queue(
            self.message(result_envelope(), partition=0, offset=7),
            self.message(result_envelope(), partition=1, offset=3),
            self.message(result_envelope(), partition=0, offset=8),
        )
        handled: list[str] = []

        consumed = self.transport.process_batch(lambda record: handled.append(record.idempotency_key))

        self.assertEqual(consumed, 3)
        self.assertEqual(len(handled), 3)
        self.producer.flush.assert_called_once()
        self.assertEqual(
            sorted(self.committed_offsets()),
            [("thor.result.lex", 0, 9), ("thor.result.lex", 1, 4)],
        )
        self.consumer.poll.assert_called_once_with(1.0)
        self.consumer.consume.assert_called_once_with(num_messages=499, timeout=0)

    def test_idle_poll_does_not_wait_for_a_full_batch(self) -> None:
        self.transport.start()
        self.consumer.poll.return_value = None

        self.assertEqual(self.transport.process_batch(Mock()), 0)
        self.consumer.consume.assert_not_called()

    def test_failure_inside_a_batch_commits_nothing(self) -> None:
        self.transport.start()
        self.queue(
            self.message(result_envelope(), offset=1),
            self.message(result_envelope(), offset=2),
        )
        calls: list[int] = []

        def handler(record: object) -> None:
            calls.append(1)
            if len(calls) == 2:
                raise RuntimeError("store unavailable")

        with self.assertRaisesRegex(RuntimeError, "store unavailable"):
            self.transport.process_batch(handler)

        self.consumer.commit.assert_not_called()
        with self.assertRaisesRegex(RuntimeError, "recreate it to replay"):
            self.transport.process_batch(handler)

    def test_invalid_records_are_dead_lettered_alongside_valid_ones(self) -> None:
        metadata = self.metadata(partition_count=3)
        metadata.topics["thor.dlq"] = SimpleNamespace(error=None, partitions={0: object()})
        self.producer.list_topics.return_value = metadata
        transport = KafkaTransport(
            KafkaTransportConfig(
                bootstrap_servers="localhost:9092",
                group_id="thor-tests",
                service_names=("lex",),
                dead_letter_topic="thor.dlq",
            )
        )
        self.queue(
            self.message(result_envelope(), key=b"forged.com", offset=5),
            self.message(result_envelope(), offset=6),
        )
        handler = Mock()

        self.assertEqual(transport.process_batch(handler), 2)

        handler.assert_called_once()
        self.assertEqual(self.producer.produce.call_args.kwargs["topic"], "thor.dlq")
        self.assertEqual(self.committed_offsets(), [("thor.result.lex", 1, 7)])

    def test_poison_records_are_dead_lettered_alongside_valid_ones(self) -> None:
        transport = self.transport_with_dead_letters()
        self.queue(self.message(result_envelope(), offset=5), self.message(result_envelope(), offset=6))
        handler = Mock(side_effect=[PoisonRecordError("ValueError: bug"), None])

        with self.assertLogs("thor_engine.kafka_transport", "ERROR"):
            self.assertEqual(transport.process_batch(handler), 2)

        self.assertEqual(handler.call_count, 2)
        call = self.producer.produce.call_args.kwargs
        self.assertEqual((call["topic"], call["headers"]), ("thor.dlq", [("thor_dlq", b"handler_error")]))
        self.assertEqual(json.loads(call["value"])["error"], "ValueError: bug")
        self.assertEqual(self.committed_offsets(), [("thor.result.lex", 1, 7)])

    def test_poison_record_stops_the_batch_without_a_dead_letter_topic(self) -> None:
        self.transport.start()
        self.queue(self.message(result_envelope()))

        with self.assertRaises(PoisonRecordError):
            self.transport.process_batch(Mock(side_effect=PoisonRecordError("ValueError: bug")))

        self.consumer.commit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
