"""Kafka transport and JSON message contracts for THOR V1.

This module owns Kafka I/O only. The engine supplies a handler that applies
one decoded input event to its store and may publish the resulting dispatch
or finish events through :class:`KafkaTransport`.
"""

from __future__ import annotations

import json
import logging
import math
import re
import time
from base64 import b64encode
from collections import OrderedDict, deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from confluent_kafka import Consumer, KafkaException, Message, Producer, TopicPartition

from thor_engine.metrics import MetricsEndpoint, TransportMetrics


ENLIST_TOPIC = "thor.enlist"
DISPATCH_TOPIC_PREFIX = "thor.dispatch."
RESULT_TOPIC_PREFIX = "thor.result."
FINISH_TOPIC = "thor.finish"
# Java-compatible key hashing. Every THOR producer must use it, otherwise one
# domain lands on different partition numbers in different topics.
PARTITIONER = "murmur2_random"

_MESSAGE_TYPES = {
    "domain.enlist",
    "service.dispatch",
    "service.result",
    "domain.finish",
}
_SERVICE_NAME = re.compile(r"^[A-Za-z0-9._-]+$")
_CORRELATION_HEADER = "correlation_id"
_LOGGER = logging.getLogger("thor.audit")
_MAX_TRACKED_DISPATCHES = 100_000
_DISPATCH_TRACKING_TTL_SECONDS = 3_600.0
_MAX_TERMINAL_DOMAINS = 100_000
_TERMINAL_TTL_SECONDS = 86_400.0
_MAX_RECORDED_DELIVERY_ERRORS = 1_000
# Deep enough for any realistic fact document, shallow enough that nothing
# downstream (store encoding, dispatch snapshots) can hit the recursion limit.
MAX_PAYLOAD_DEPTH = 64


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
        except RecursionError as exc:
            raise KafkaContractError("Kafka payload is nested too deeply") from exc
        if not isinstance(value, dict):
            raise KafkaContractError("Kafka payload must be a JSON object")
        _validate_payload_values(value)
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
    max_batch_size: int = 500
    metadata_timeout_seconds: float = 10.0
    delivery_timeout_seconds: float = 30.0
    dead_letter_topic: str | None = None
    metrics_host: str | None = None
    metrics_port: int = 9100

    def __post_init__(self) -> None:
        if not self.bootstrap_servers.strip():
            raise ValueError("bootstrap_servers must not be empty")
        if not self.group_id.strip():
            raise ValueError("group_id must not be empty")
        if self.poll_timeout_seconds <= 0:
            raise ValueError("poll_timeout_seconds must be positive")
        if self.max_batch_size < 1:
            raise ValueError("max_batch_size must be positive")
        if self.metadata_timeout_seconds <= 0 or self.delivery_timeout_seconds <= 0:
            raise ValueError("Kafka timeouts must be positive")
        if self.metrics_host is not None and not self.metrics_host.strip():
            raise ValueError("metrics_host must not be empty when enabled")
        if not 1 <= self.metrics_port <= 65535:
            raise ValueError("metrics_port must be between 1 and 65535")
        if self.dead_letter_topic is not None and not self.dead_letter_topic.strip():
            raise ValueError("dead_letter_topic must not be empty when enabled")
        if self.common_options.get("group.protocol", "classic") != "classic" or (
            self.consumer_options.get("group.protocol", "classic") != "classic"
        ):
            raise ValueError("THOR partition affinity requires the classic range assignor")
        if len(set(self.service_names)) != len(self.service_names):
            raise ValueError("service_names must not contain duplicates")
        for service in self.service_names:
            _validate_service_name(service)
        if self.dead_letter_topic in {
            ENLIST_TOPIC,
            FINISH_TOPIC,
            *(f"{DISPATCH_TOPIC_PREFIX}{service}" for service in self.service_names),
            *(f"{RESULT_TOPIC_PREFIX}{service}" for service in self.service_names),
        }:
            raise ValueError("dead_letter_topic must not be a THOR input or output topic")


@dataclass(frozen=True, slots=True)
class KafkaRecord:
    """A validated input event together with its broker position."""

    envelope: Envelope
    topic: str
    partition: int
    offset: int

    @property
    def idempotency_key(self) -> str:
        """Stable broker identity to store atomically with engine mutations."""
        return f"kafka:{self.topic}:{self.partition}:{self.offset}"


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
                "partitioner": PARTITIONER,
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
        # Keep callback error detail bounded during large producer fan-outs.
        self._delivery_errors: deque[str] = deque(maxlen=_MAX_RECORDED_DELIVERY_ERRORS)
        self._delivery_error_total = 0
        self.metrics = TransportMetrics()
        self._metrics_endpoint: MetricsEndpoint | None = None
        self._dispatch_started: OrderedDict[tuple[str, str], float] = OrderedDict()
        self._active_domain_versions: dict[str, str] = {}
        self._terminal_domain_versions: OrderedDict[str, tuple[str, float]] = OrderedDict()
        self._active_version_counts: dict[str, int] = {}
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

    @property
    def required_topics(self) -> tuple[str, ...]:
        """Topics which must exist before consuming begins."""
        topics = self.input_topics + self.output_topics
        if self.config.dead_letter_topic is not None:
            topics += (self.config.dead_letter_topic,)
        return topics

    def start(self) -> None:
        """Check topic provisioning and begin consuming the engine inputs."""
        self._ensure_open()
        if self._started:
            return
        self._validate_topic_partitioning()
        if self.config.metrics_host is not None:
            self._metrics_endpoint = MetricsEndpoint(
                self.metrics, self.config.metrics_host, self.config.metrics_port
            )
            self._metrics_endpoint.start()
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

    def track_domain_flow(self, domain: str, flow_version: str) -> None:
        """Track an enlisted domain's pinned flow version for drain metrics.

        Call this when the engine assigns the active flow version to a domain.
        Dispatches also register their version automatically.
        """
        if not domain or not flow_version:
            raise ValueError("domain and flow_version must not be empty")
        self._set_active_flow(domain, flow_version)

    def record_late_result_drop(
        self, envelope: Envelope, *, flow_version: str | None = None
    ) -> None:
        """Count and audit a service result dropped by the engine after halt.

        The engine owns terminal-state decisions and must call this at the
        point where it drops a late result.
        """
        if envelope.type != "service.result":
            raise KafkaContractError("late-result drops must be service.result messages")
        version = flow_version or self._active_domain_versions.get(envelope.domain, "unknown")
        self.metrics.inc(
            "thor_late_results_dropped_total",
            flow_version=version,
        )
        _LOGGER.warning(
            json.dumps(
                {
                    "event": "late_result_dropped",
                    "domain": envelope.domain,
                    "node_id": envelope.data["node_id"],
                    "service": envelope.data["service"],
                    "correlation_id": envelope.correlation_id,
                    "flow_version": version,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
        )

    def process_one(self, handler: Callable[[KafkaRecord], None]) -> bool:
        """Process one input record; return False if the poll timed out.

        The handler should perform the engine's store update and enqueue any
        resulting dispatch/finish messages using this transport. It must return
        only after its synchronous store writes have been acknowledged.
        """
        self._ensure_started()
        message = self._consumer.poll(self.config.poll_timeout_seconds)
        if message is None:
            return False
        return self._process_messages([message], handler) > 0

    def process_batch(self, handler: Callable[[KafkaRecord], None]) -> int:
        """Process up to ``max_batch_size`` records; return how many were consumed.

        Outputs are flushed and offsets committed once for the whole batch,
        which removes two broker round trips per record. A failure anywhere
        leaves the entire batch uncommitted, so the handler must be idempotent
        per record (see :attr:`KafkaRecord.idempotency_key`).
        """
        self._ensure_started()
        messages = self._consumer.consume(
            num_messages=self.config.max_batch_size,
            timeout=self.config.poll_timeout_seconds,
        )
        return self._process_messages(messages, handler)

    def run(self, handler: Callable[[KafkaRecord], None], stop: Callable[[], bool]) -> None:
        """Consume batches until ``stop`` returns true. Exceptions intentionally escape."""
        self._ensure_started()
        while not stop():
            self.process_batch(handler)

    def _ensure_started(self) -> None:
        self._ensure_open()
        if not self._started:
            self.start()

    def _process_messages(
        self, messages: list[Message], handler: Callable[[KafkaRecord], None]
    ) -> int:
        if not messages:
            return 0
        handled: list[tuple[KafkaRecord, float]] = []
        dead_lettered = 0
        try:
            for message in messages:
                if message.error() is not None:
                    raise KafkaException(message.error())
                try:
                    record = self._decode(message)
                except KafkaContractError as exc:
                    self._queue_dead_letter(message, exc)
                    dead_lettered += 1
                    continue
                started = time.monotonic()
                self._dispatch_to_handler(record, handler)
                handled.append((record, time.monotonic() - started))
            self.flush()
            self._commit(messages)
        except Exception:
            # Do not let a caller continue to a later offset in this partition:
            # committing it could implicitly commit this failed record too.
            self._poisoned = True
            raise

        if dead_lettered:
            self.metrics.inc(
                "thor_kafka_events_total",
                dead_lettered,
                direction="dead_lettered",
                type="invalid",
                topic=self.config.dead_letter_topic,
            )
        for record, elapsed in handled:
            envelope = record.envelope
            self.metrics.inc(
                "thor_kafka_events_total", direction="consumed", type=envelope.type, topic=record.topic
            )
            self.metrics.observe("thor_event_processing_seconds", elapsed, type=envelope.type)
            if envelope.type == "service.result":
                self._record_node_latency(envelope)
        return len(messages)

    def _decode(self, message: Message) -> KafkaRecord:
        envelope = Envelope.from_json_bytes(message.value())
        self._validate_correlation_header(message, envelope)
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
        return KafkaRecord(
            envelope=envelope,
            topic=message.topic(),
            partition=message.partition(),
            offset=message.offset(),
        )

    def _dispatch_to_handler(self, record: KafkaRecord, handler: Callable[[KafkaRecord], None]) -> None:
        envelope = record.envelope
        terminal_version = (
            self._terminal_version_for(envelope.domain) if envelope.type == "service.result" else None
        )
        if terminal_version is not None:
            self.record_late_result_drop(envelope, flow_version=terminal_version)
        else:
            handler(record)

    def _commit(self, messages: list[Message]) -> None:
        next_offsets: dict[tuple[str, int], int] = {}
        for message in messages:
            next_offsets[(message.topic(), message.partition())] = message.offset() + 1
        committed = self._consumer.commit(
            offsets=[
                TopicPartition(topic, partition, offset)
                for (topic, partition), offset in next_offsets.items()
            ],
            asynchronous=False,
        )
        for partition in committed or ():
            if partition.error is not None:
                raise KafkaException(partition.error)

    def flush(self) -> None:
        """Wait for queued outputs and raise if any delivery failed."""
        pending = self._producer.flush(self.config.delivery_timeout_seconds)
        errors = list(self._delivery_errors)
        error_total = self._delivery_error_total
        self._delivery_errors.clear()
        self._delivery_error_total = 0
        if pending or error_total:
            details = []
            if pending:
                details.append(f"{pending} output record(s) remain undelivered")
            if error_total:
                omitted = error_total - len(errors)
                detail = "; ".join(errors)
                if omitted:
                    detail += f"; {omitted} additional delivery error(s) omitted"
                details.append(f"{error_total} delivery error(s): {detail}")
            raise KafkaDeliveryError("Kafka output delivery failed: " + "; ".join(details))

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
            if self._metrics_endpoint is not None:
                self._metrics_endpoint.close()
                self._metrics_endpoint = None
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
        self._produce(
            topic=topic,
            key=envelope.domain.encode("utf-8"),
            value=envelope.to_json_bytes(),
            headers=[(_CORRELATION_HEADER, envelope.correlation_id.encode("utf-8"))],
            on_delivery=lambda error, message: self._on_delivery(error, message, envelope),
        )

    def _produce(self, **record: Any) -> None:
        """Queue one record, waiting for room while the producer queue is full."""
        queued_at = time.monotonic()
        while True:
            try:
                self._producer.produce(**record)
                self._producer.poll(0)
                return
            except BufferError:
                remaining = self.config.delivery_timeout_seconds - (time.monotonic() - queued_at)
                if remaining <= 0:
                    raise KafkaDeliveryError(f"Kafka producer queue remained full for {record['topic']}")
                self._producer.poll(min(0.1, remaining))

    def _queue_dead_letter(self, message: Message, error: KafkaContractError) -> None:
        """Queue an invalid input for the DLQ; it is committed with its batch.

        Only validation failures are eligible.  Handler failures may have
        already changed the engine store, so moving them to a DLQ here could
        silently lose work unless the handler has its own atomic idempotency
        transaction.
        """
        topic = self.config.dead_letter_topic
        if topic is None:
            raise error
        payload = {
            "source": {
                "topic": message.topic(),
                "partition": message.partition(),
                "offset": message.offset(),
            },
            "error": str(error),
            "key_base64": _base64_or_none(message.key()),
            "value_base64": _base64_or_none(message.value()),
            "headers": [
                {"key": key, "value_base64": _base64_or_none(value)}
                for key, value in (message.headers() or [])
            ],
        }
        self._produce(
            topic=topic,
            key=message.key(),
            value=json.dumps(payload, separators=(",", ":")).encode("utf-8"),
            headers=[("thor_dlq", b"validation_error")],
            on_delivery=self._on_dead_letter_delivery,
        )

    def _on_dead_letter_delivery(self, error: Any, message: Message) -> None:
        if error is not None:
            self._delivery_error_total += 1
            self._delivery_errors.append(
                f"{message.topic()}[{message.partition()}]@{message.offset()}: {error}"
            )
            self.metrics.inc("thor_kafka_delivery_errors_total", topic=message.topic())
            return
        self.metrics.inc(
            "thor_kafka_events_total",
            direction="produced",
            type="dead_letter",
            topic=message.topic(),
        )

    def _on_delivery(self, error: Any, message: Message, envelope: Envelope) -> None:
        if error is not None:
            self._delivery_error_total += 1
            self._delivery_errors.append(
                f"{message.topic()}[{message.partition()}]@{message.offset()}: {error}"
            )
            self.metrics.inc(
                "thor_kafka_delivery_errors_total", topic=message.topic()
            )
            if envelope.type == "service.dispatch":
                self._dispatch_started.pop(
                    (envelope.domain, envelope.data["node_id"]), None
                )
            return

        self.metrics.inc(
            "thor_kafka_events_total",
            direction="produced",
            type=envelope.type,
            topic=message.topic(),
        )
        if envelope.type == "service.dispatch":
            self._remember_dispatch(envelope)
            self._set_active_flow(envelope.domain, envelope.data["flow_version"])
        elif envelope.type == "domain.finish":
            self._record_verdict(envelope)
            self._remove_active_flow(envelope.domain)

    def _validate_correlation_header(self, message: Message, envelope: Envelope) -> None:
        headers = message.headers() or []
        if not isinstance(headers, (list, tuple)):
            headers = []
        values = [value for key, value in headers if key == _CORRELATION_HEADER]
        if len(values) > 1:
            raise KafkaContractError("Kafka record has duplicate correlation_id headers")
        if not values:
            # Older services in the orchestrator branch only propagate the
            # envelope field. Accept that wire format while measuring rollout.
            self.metrics.inc(
                "thor_correlation_headers_missing_total", type=envelope.type
            )
            return
        try:
            header_id = values[0].decode("utf-8") if values[0] is not None else None
        except UnicodeDecodeError as exc:
            raise KafkaContractError("correlation_id header must be UTF-8") from exc
        if header_id != envelope.correlation_id:
            raise KafkaContractError(
                "Kafka correlation_id header does not match envelope correlation_id"
            )

    def _record_node_latency(self, envelope: Envelope) -> None:
        self._expire_dispatches(time.monotonic())
        key = (envelope.domain, envelope.data["node_id"])
        started = self._dispatch_started.pop(key, None)
        if started is None:
            return
        self.metrics.observe(
            "thor_node_latency_seconds",
            time.monotonic() - started,
            service=envelope.data["service"],
        )

    def _set_active_flow(self, domain: str, flow_version: str) -> None:
        previous = self._active_domain_versions.get(domain)
        if previous == flow_version:
            return
        if previous is not None:
            self._active_version_counts[previous] -= 1
            if self._active_version_counts[previous] == 0:
                self._active_version_counts.pop(previous)
            self.metrics.set_gauge(
                "thor_domains_active",
                self._active_version_counts.get(previous, 0),
                flow_version=previous,
            )
        self._active_domain_versions[domain] = flow_version
        self._terminal_domain_versions.pop(domain, None)
        self._active_version_counts[flow_version] = (
            self._active_version_counts.get(flow_version, 0) + 1
        )
        self.metrics.set_gauge(
            "thor_domains_active",
            self._active_version_counts[flow_version],
            flow_version=flow_version,
        )

    def _remove_active_flow(self, domain: str) -> None:
        previous = self._active_domain_versions.pop(domain, None)
        if previous is not None:
            self._active_version_counts[previous] -= 1
            if self._active_version_counts[previous] == 0:
                self._active_version_counts.pop(previous)
            self.metrics.set_gauge(
                "thor_domains_active",
                self._active_version_counts.get(previous, 0),
                flow_version=previous,
            )

    def _record_verdict(self, envelope: Envelope) -> None:
        data = envelope.data
        gate_id = data.get("verdict_gate")
        verdict = data.get("verdict")
        case = data.get("case", verdict)
        flow_version = data.get("flow_version", "unknown")
        state = data.get("state", "unknown")
        self._remember_terminal(envelope.domain, flow_version)
        audit = {
            "event": "domain_verdict",
            "domain": envelope.domain,
            "correlation_id": envelope.correlation_id,
            "gate_id": gate_id,
            "case": case,
            "verdict": verdict,
            "state": state,
            "flow_version": flow_version,
        }
        _LOGGER.info(json.dumps(audit, sort_keys=True, separators=(",", ":")))
        self.metrics.inc(
            "thor_verdicts_total",
            state=state,
            verdict=verdict if verdict is not None else "none",
            gate_id=gate_id if gate_id is not None else "none",
            flow_version=flow_version,
        )

    def _remember_dispatch(self, envelope: Envelope) -> None:
        now = time.monotonic()
        self._expire_dispatches(now)
        key = (envelope.domain, envelope.data["node_id"])
        self._dispatch_started[key] = now
        self._dispatch_started.move_to_end(key)
        while len(self._dispatch_started) > _MAX_TRACKED_DISPATCHES:
            self._dispatch_started.popitem(last=False)

    def _expire_dispatches(self, now: float) -> None:
        cutoff = now - _DISPATCH_TRACKING_TTL_SECONDS
        while self._dispatch_started:
            _key, started = next(iter(self._dispatch_started.items()))
            if started >= cutoff:
                break
            self._dispatch_started.popitem(last=False)

    def _remember_terminal(self, domain: str, flow_version: str) -> None:
        now = time.monotonic()
        self._expire_terminal_domains(now)
        self._terminal_domain_versions[domain] = (flow_version, now)
        self._terminal_domain_versions.move_to_end(domain)
        while len(self._terminal_domain_versions) > _MAX_TERMINAL_DOMAINS:
            self._terminal_domain_versions.popitem(last=False)

    def _terminal_version_for(self, domain: str) -> str | None:
        now = time.monotonic()
        self._expire_terminal_domains(now)
        entry = self._terminal_domain_versions.get(domain)
        return entry[0] if entry is not None else None

    def _expire_terminal_domains(self, now: float) -> None:
        cutoff = now - _TERMINAL_TTL_SECONDS
        while self._terminal_domain_versions:
            _domain, (_version, finished_at) = next(iter(self._terminal_domain_versions.items()))
            if finished_at >= cutoff:
                break
            self._terminal_domain_versions.popitem(last=False)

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
        topics = set(self.required_topics)
        missing = sorted(topics - set(metadata.topics))
        if missing:
            raise RuntimeError(
                "Kafka topics must be provisioned before engine startup; missing: "
                + ", ".join(missing)
            )

        counts: dict[str, int] = {}
        affinity_topics = set(self.input_topics + self.output_topics)
        for topic in sorted(topics):
            topic_metadata = metadata.topics[topic]
            if topic_metadata.error is not None:
                raise RuntimeError(f"cannot read Kafka metadata for {topic}: {topic_metadata.error}")
            count = len(topic_metadata.partitions)
            if count < 1:
                raise RuntimeError(f"Kafka topic {topic} has no partitions")
            if topic in affinity_topics:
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


def utc_timestamp() -> str:
    """Current time in the envelope timestamp format."""
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _validate_payload_values(payload: Any) -> None:
    """Reject what JSON parsing accepts but the store or Kafka cannot carry.

    Such a record would pass validation and then fail inside the handler on
    every redelivery, stopping the partition for good. Rejected here, it goes
    to the dead-letter topic instead.
    """
    pending = [(payload, 1)]
    while pending:
        value, depth = pending.pop()
        if depth > MAX_PAYLOAD_DEPTH:
            raise KafkaContractError(f"payload is nested deeper than {MAX_PAYLOAD_DEPTH} levels")
        if isinstance(value, dict):
            for key, child in value.items():
                _require_encodable(key)
                pending.append((child, depth + 1))
        elif isinstance(value, list):
            pending.extend((child, depth + 1) for child in value)
        elif isinstance(value, str):
            _require_encodable(value)
        elif isinstance(value, float) and not math.isfinite(value):
            raise KafkaContractError("payload contains a number outside the JSON range")


def _require_encodable(text: str) -> None:
    try:
        text.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise KafkaContractError("payload contains an unpaired UTF-16 surrogate") from exc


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


def _base64_or_none(value: bytes | None) -> str | None:
    return b64encode(value).decode("ascii") if value is not None else None
