"""Kafka transport and JSON message contracts for THOR V1.

This module owns Kafka I/O only. The engine supplies a handler that applies
one decoded input event to its store and may publish the resulting dispatch
or finish events through :class:`KafkaTransport`.
"""

from __future__ import annotations

import json
import re
import time
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from confluent_kafka import Consumer, KafkaException, Message, Producer


ENLIST_TOPIC = "thor.enlist"
DISPATCH_TOPIC_PREFIX = "thor.dispatch."
RESULT_TOPIC_PREFIX = "thor.result."
FINISH_TOPIC = "thor.finish"

_MESSAGE_TYPES = {
    "domain.enlist",
    "service.dispatch",
    "service.result",
    "domain.finish",
}
_SERVICE_NAME = re.compile(r"^[A-Za-z0-9._-]+$")


class KafkaContractError(ValueError):
    """A Kafka payload or record does not follow the THOR V1 contract."""


class KafkaDeliveryError(RuntimeError):
    """An output record failed to reach Kafka."""


@dataclass(frozen=True, slots=True)
class Envelope:
    """The common JSON envelope used by all THOR Kafka messages."""

    type: str
    schema_version: int
    correlation_id: str
    domain: str
    occurred_at: str
    data: Mapping[str, Any]
    id: str | None = None

    def __post_init__(self) -> None:
        _validate_envelope(self.as_dict())

    def as_dict(self) -> dict[str, Any]:
        envelope: dict[str, Any] = {
            "type": self.type,
            "schema_version": self.schema_version,
            "correlation_id": self.correlation_id,
            "domain": self.domain,
            "occurred_at": self.occurred_at,
            "data": dict(self.data),
        }
        if self.id is not None:
            envelope["id"] = self.id
        return envelope

    def to_json_bytes(self) -> bytes:
        """Serialize the envelope as compact UTF-8 JSON (V1 wire format)."""
        try:
            return json.dumps(
                self.as_dict(),
                ensure_ascii=False,
                allow_nan=False,
                separators=(",", ":"),
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise KafkaContractError(f"message is not JSON serializable: {exc}") from exc

    @classmethod
    def from_json_bytes(cls, payload: bytes | None) -> Envelope:
        if payload is None:
            raise KafkaContractError("Kafka message has no value")
        try:
            value = json.loads(
                payload.decode("utf-8"),
                parse_constant=lambda token: (_ for _ in ()).throw(
                    ValueError(f"non-JSON numeric constant {token}")
                ),
            )
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            raise KafkaContractError(f"invalid JSON Kafka payload: {exc}") from exc
        if not isinstance(value, dict):
            raise KafkaContractError("Kafka payload must be a JSON object")
        _validate_envelope(value)
        return cls(
            type=value["type"],
            schema_version=value["schema_version"],
            correlation_id=value["correlation_id"],
            domain=value["domain"],
            occurred_at=value["occurred_at"],
            data=value["data"],
            id=value.get("id"),
        )


@dataclass(frozen=True, slots=True)
class KafkaTransportConfig:
    """Connection and deployment settings for the engine's Kafka transport.

    ``service_names`` must contain every service in the deployed catalogue;
    all of their dispatch and result topics are checked at startup.
    """

    bootstrap_servers: str
    group_id: str
    service_names: tuple[str, ...] = ()
    client_id: str = "thor-engine"
    common_options: Mapping[str, Any] = field(default_factory=dict)
    producer_options: Mapping[str, Any] = field(default_factory=dict)
    consumer_options: Mapping[str, Any] = field(default_factory=dict)
    poll_timeout_seconds: float = 1.0
    metadata_timeout_seconds: float = 10.0
    delivery_timeout_seconds: float = 30.0

    def __post_init__(self) -> None:
        if not self.bootstrap_servers.strip():
            raise ValueError("bootstrap_servers must not be empty")
        if not self.group_id.strip():
            raise ValueError("group_id must not be empty")
        if self.poll_timeout_seconds <= 0:
            raise ValueError("poll_timeout_seconds must be positive")
        if self.metadata_timeout_seconds <= 0 or self.delivery_timeout_seconds <= 0:
            raise ValueError("Kafka timeouts must be positive")
        if self.common_options.get("group.protocol", "classic") != "classic" or (
            self.consumer_options.get("group.protocol", "classic") != "classic"
        ):
            raise ValueError("THOR partition affinity requires the classic range assignor")
        if len(set(self.service_names)) != len(self.service_names):
            raise ValueError("service_names must not contain duplicates")
        for service in self.service_names:
            _validate_service_name(service)


@dataclass(frozen=True, slots=True)
class KafkaRecord:
    """A validated input event together with its broker position."""

    envelope: Envelope
    topic: str
    partition: int
    offset: int


class KafkaTransport:
    """THOR's Kafka producers and enlist/result consumer.

    Offsets are committed only after the application handler returns and all
    records it enqueued have received broker acknowledgements. A failed
    handler or output delivery leaves the input offset uncommitted for replay.
    """

    def __init__(self, config: KafkaTransportConfig) -> None:
        self.config = config
        common = dict(config.common_options)
        self._producer = Producer(
            {
                **common,
                **dict(config.producer_options),
                "bootstrap.servers": config.bootstrap_servers,
                "client.id": f"{config.client_id}-producer",
                "enable.idempotence": True,
                # Make partition selection consistent with the Java Kafka
                # producer and with other THOR producers using this setting.
                "partitioner": "murmur2_random",
            }
        )
        self._consumer = Consumer(
            {
                **common,
                **dict(config.consumer_options),
                "bootstrap.servers": config.bootstrap_servers,
                "group.id": config.group_id,
                "client.id": f"{config.client_id}-consumer",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
                # The range assignor assigns the same partition number from
                # each equally-partitioned subscribed topic to the same member.
                "partition.assignment.strategy": "range",
            }
        )
        self._delivery_errors: deque[str] = deque()
        self._started = False
        self._closed = False
        self._poisoned = False

    @property
    def input_topics(self) -> tuple[str, ...]:
        return (ENLIST_TOPIC,) + tuple(
            f"{RESULT_TOPIC_PREFIX}{service}" for service in self.config.service_names
        )

    @property
    def output_topics(self) -> tuple[str, ...]:
        return (FINISH_TOPIC,) + tuple(
            f"{DISPATCH_TOPIC_PREFIX}{service}" for service in self.config.service_names
        )

    def start(self) -> None:
        """Check topic provisioning and begin consuming the engine inputs."""
        self._ensure_open()
        if self._started:
            return
        self._validate_topic_partitioning()
        self._consumer.subscribe(list(self.input_topics))
        self._started = True

    def publish_dispatch(self, envelope: Envelope) -> None:
        if envelope.type != "service.dispatch":
            raise KafkaContractError("publish_dispatch requires service.dispatch")
        service = envelope.data["service"]
        if service not in self.config.service_names:
            raise KafkaContractError(f"unknown service in dispatch: {service}")
        self._publish(f"{DISPATCH_TOPIC_PREFIX}{service}", envelope)

    def publish_finish(self, envelope: Envelope) -> None:
        if envelope.type != "domain.finish":
            raise KafkaContractError("publish_finish requires domain.finish")
        self._publish(FINISH_TOPIC, envelope)

    def process_one(self, handler: Callable[[KafkaRecord], None]) -> bool:
        """Process one input record; return False if the poll timed out.

        The handler should perform the engine's store update and enqueue any
        resulting dispatch/finish messages using this transport. It must return
        only after its synchronous store writes have been acknowledged.
        """
        self._ensure_open()
        if not self._started:
            self.start()

        message = self._consumer.poll(self.config.poll_timeout_seconds)
        if message is None:
            return False
        if message.error() is not None:
            raise KafkaException(message.error())

        try:
            envelope = Envelope.from_json_bytes(message.value())
            key = message.key()
            if key is None:
                raise KafkaContractError("Kafka record key is required")
            try:
                decoded_key = key.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise KafkaContractError("Kafka record key must be UTF-8") from exc
            if decoded_key != envelope.domain:
                raise KafkaContractError(
                    f"record key {decoded_key!r} does not match envelope domain {envelope.domain!r}"
                )
            expected_topic = self._input_topic_for(envelope)
            if message.topic() != expected_topic:
                raise KafkaContractError(
                    f"{envelope.type} for service {envelope.data.get('service')!r} "
                    f"arrived on {message.topic()!r}; expected {expected_topic!r}"
                )

            record = KafkaRecord(
                envelope=envelope,
                topic=message.topic(),
                partition=message.partition(),
                offset=message.offset(),
            )
            handler(record)
            self.flush()
            committed = self._consumer.commit(message=message, asynchronous=False)
            for partition in committed or ():
                if partition.error is not None:
                    raise KafkaException(partition.error)
            return True
        except Exception:
            # Do not let a caller continue to a later offset in this partition:
            # committing it could implicitly commit this failed record too.
            self._poisoned = True
            raise

    def run(self, handler: Callable[[KafkaRecord], None], stop: Callable[[], bool]) -> None:
        """Poll until ``stop`` returns true. Exceptions intentionally escape."""
        if not self._started:
            self.start()
        while not stop():
            self.process_one(handler)

    def flush(self) -> None:
        """Wait for queued outputs and raise if any delivery failed."""
        pending = self._producer.flush(self.config.delivery_timeout_seconds)
        errors = list(self._delivery_errors)
        self._delivery_errors.clear()
        if pending:
            raise KafkaDeliveryError(f"{pending} Kafka output record(s) remain undelivered")
        if errors:
            raise KafkaDeliveryError("Kafka output delivery failed: " + "; ".join(errors))

    def close(self) -> None:
        if self._closed:
            return
        delivery_error: Exception | None = None
        try:
            self.flush()
        except Exception as exc:  # make sure the consumer leaves its group
            delivery_error = exc
        try:
            self._consumer.close()
        finally:
            self._closed = True
        if delivery_error is not None:
            raise delivery_error

    def __enter__(self) -> KafkaTransport:
        self.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, traceback: Any) -> None:
        self.close()

    def _publish(self, topic: str, envelope: Envelope) -> None:
        self._ensure_open()
        allowed = set(self.output_topics)
        if topic not in allowed:
            raise KafkaContractError(f"topic {topic!r} is not a configured engine output")
        queued_at = time.monotonic()
        while True:
            try:
                self._producer.produce(
                    topic=topic,
                    key=envelope.domain.encode("utf-8"),
                    value=envelope.to_json_bytes(),
                    on_delivery=self._on_delivery,
                )
                self._producer.poll(0)
                return
            except BufferError:
                remaining = self.config.delivery_timeout_seconds - (time.monotonic() - queued_at)
                if remaining <= 0:
                    raise KafkaDeliveryError("Kafka producer queue remained full")
                self._producer.poll(min(0.1, remaining))

    def _on_delivery(self, error: Any, message: Message) -> None:
        if error is not None:
            self._delivery_errors.append(
                f"{message.topic()}[{message.partition()}]@{message.offset()}: {error}"
            )

    def _input_topic_for(self, envelope: Envelope) -> str:
        if envelope.type == "domain.enlist":
            return ENLIST_TOPIC
        if envelope.type == "service.result":
            service = envelope.data["service"]
            if service not in self.config.service_names:
                raise KafkaContractError(f"result from unknown service: {service}")
            return f"{RESULT_TOPIC_PREFIX}{service}"
        raise KafkaContractError(f"engine cannot consume message type {envelope.type!r}")

    def _validate_topic_partitioning(self) -> None:
        metadata = self._producer.list_topics(timeout=self.config.metadata_timeout_seconds)
        topics = set(self.input_topics + self.output_topics)
        missing = sorted(topics - set(metadata.topics))
        if missing:
            raise RuntimeError(
                "Kafka topics must be provisioned before engine startup; missing: "
                + ", ".join(missing)
            )

        counts: dict[str, int] = {}
        for topic in sorted(topics):
            topic_metadata = metadata.topics[topic]
            if topic_metadata.error is not None:
                raise RuntimeError(f"cannot read Kafka metadata for {topic}: {topic_metadata.error}")
            count = len(topic_metadata.partitions)
            if count < 1:
                raise RuntimeError(f"Kafka topic {topic} has no partitions")
            counts[topic] = count

        unique_counts = set(counts.values())
        if len(unique_counts) != 1:
            rendered = ", ".join(f"{topic}={count}" for topic, count in counts.items())
            raise RuntimeError(
                "all THOR topics must have the same partition count for domain affinity: "
                + rendered
            )

    def _ensure_open(self) -> None:
        if self._closed:
            raise RuntimeError("KafkaTransport is closed")
        if self._poisoned:
            raise RuntimeError("KafkaTransport failed while processing a record; recreate it to replay")


def _validate_envelope(value: Mapping[str, Any]) -> None:
    required = {"type", "schema_version", "correlation_id", "domain", "occurred_at", "data"}
    missing = required - value.keys()
    if missing:
        raise KafkaContractError("envelope is missing: " + ", ".join(sorted(missing)))
    message_type = _require_string(value["type"], "type")
    if message_type not in _MESSAGE_TYPES:
        raise KafkaContractError(f"unsupported message type: {value['type']!r}")
    if type(value["schema_version"]) is not int or value["schema_version"] != 1:
        raise KafkaContractError(
            f"unsupported schema_version {value['schema_version']!r}; this engine supports V1"
        )
    _require_string(value["correlation_id"], "correlation_id")
    _require_string(value["domain"], "domain")
    if "id" in value and value["id"] is not None:
        _require_string(value["id"], "id")
    _validate_utc_timestamp(value["occurred_at"], "occurred_at")
    if not isinstance(value["data"], Mapping):
        raise KafkaContractError("envelope data must be a JSON object")
    _validate_message_data(value["type"], value["data"])


def _validate_message_data(message_type: str, data: Mapping[str, Any]) -> None:
    if message_type == "domain.enlist":
        _require_string(data.get("origin"), "data.origin")
        _require_object(data.get("args"), "data.args")
    elif message_type == "service.dispatch":
        _require_string(data.get("node_id"), "data.node_id")
        _validate_service_name(data.get("service"))
        _require_string(data.get("flow_version"), "data.flow_version")
        _require_object(data.get("args"), "data.args")
        _require_object(data.get("facts"), "data.facts")
    elif message_type == "service.result":
        _require_string(data.get("node_id"), "data.node_id")
        _validate_service_name(data.get("service"))
        outcome = _require_string(data.get("outcome"), "data.outcome")
        if outcome not in {"success", "error", "skip"}:
            raise KafkaContractError("data.outcome must be success, error, or skip")
        facts = _require_object(data.get("facts"), "data.facts")
        if "error" not in data:
            raise KafkaContractError("data.error is required; use null when there is no error")
        error = data.get("error")
        if outcome == "error":
            if not isinstance(error, Mapping):
                raise KafkaContractError("data.error must be an object when outcome is error")
            _require_string(error.get("code"), "data.error.code")
            _require_string(error.get("message"), "data.error.message")
        elif error is not None:
            raise KafkaContractError("data.error must be null unless outcome is error")
        if outcome != "success" and facts:
            raise KafkaContractError("data.facts must be empty unless outcome is success")
        attempts = data.get("attempts")
        if type(attempts) is not int or attempts < 1:
            raise KafkaContractError("data.attempts must be a positive integer")
        if "retry_log" in data and not isinstance(data["retry_log"], list):
            raise KafkaContractError("data.retry_log must be an array")
    elif message_type == "domain.finish":
        required = {
            "state",
            "verdict",
            "verdict_threat",
            "verdict_gate",
            "flow_version",
            "finished_at",
            "store_key",
        }
        missing = required - data.keys()
        if missing:
            raise KafkaContractError("domain.finish data is missing: " + ", ".join(sorted(missing)))
        state = _require_string(data.get("state"), "data.state")
        if state not in {"halted", "exhausted"}:
            raise KafkaContractError("data.state must be halted or exhausted")
        verdict = data.get("verdict")
        if verdict is not None:
            _require_string(verdict, "data.verdict")
        threat = data.get("verdict_threat")
        if threat is not None:
            _require_string(threat, "data.verdict_threat")
        gate = data.get("verdict_gate")
        if gate is not None:
            _require_string(gate, "data.verdict_gate")
        _require_string(data.get("flow_version"), "data.flow_version")
        _validate_utc_timestamp(data.get("finished_at"), "data.finished_at")
        _require_string(data.get("store_key"), "data.store_key")
        if state == "exhausted":
            if verdict is not None or gate is not None or threat is not None:
                raise KafkaContractError(
                    "exhausted finish events must have null verdict, verdict_threat, and verdict_gate"
                )
        elif verdict is None or gate is None:
            raise KafkaContractError("halted finish events require a verdict and verdict_gate")


def _require_string(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value:
        raise KafkaContractError(f"{field_name} must be a non-empty string")
    return value


def _require_object(value: Any, field_name: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise KafkaContractError(f"{field_name} must be an object")
    return value


def _validate_service_name(value: Any) -> str:
    service = _require_string(value, "service")
    if service in {".", ".."} or _SERVICE_NAME.fullmatch(service) is None:
        raise KafkaContractError(f"invalid service name for Kafka topic: {service!r}")
    return service


def _validate_utc_timestamp(value: Any, field_name: str) -> None:
    text = _require_string(value, field_name)
    try:
        parsed = datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)
    except ValueError as exc:
        raise KafkaContractError(f"{field_name} must be an ISO-8601 UTC timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise KafkaContractError(f"{field_name} must be an ISO-8601 UTC timestamp")
