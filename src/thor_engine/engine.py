"""The engine process: deployed flows, Kafka transport, fact store and scheduler."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from confluent_kafka import KafkaException
from redis import RedisError

from thor_engine.flow import FlowDirectory, FlowRegistry
from thor_engine.kafka_transport import (
    KafkaDeliveryError,
    KafkaRecord,
    KafkaTransport,
    KafkaTransportConfig,
    PoisonRecordError,
)
from thor_engine.scheduler import DEFAULT_MAX_DISPATCH_BYTES, Scheduler
from thor_engine.store import DragonflyFactStoreAdapter, StaleDomainEvictor
from thor_engine.timeouts import TimeoutSweeper

log = logging.getLogger(__name__)

# Outages worth waiting out. Anything else is a bug or a misconfiguration
# and stops the engine.
TRANSIENT_ERRORS = (KafkaException, KafkaDeliveryError, RedisError)
MAX_RETRY_DELAY = 30.0
# More records failing for good than this in a minute point to a bug that hits
# every record, and dead-lettering them all would only hide it.
MAX_POISON_RECORDS_PER_MINUTE = 10


@dataclass(frozen=True, slots=True)
class EngineConfig:
    flows_dir: Path
    bootstrap_servers: str
    group_id: str
    store_url: str
    store_timeout_seconds: float = 5.0
    kafka_options: Mapping[str, Any] = field(default_factory=dict)
    dead_letter_topic: str | None = None
    metrics_host: str | None = None
    metrics_port: int = 9100
    evict_after_seconds: float = 86_400.0
    max_dispatch_bytes: int = DEFAULT_MAX_DISPATCH_BYTES
    flows_refresh_seconds: float = 10.0


class Quarantine:
    """Stops the engine when too many records fail for good.

    The scheduler marks a record it can never apply with
    :class:`PoisonRecordError` and the transport dead-letters it. Past
    ``limit`` distinct records a minute the engine stops instead; a replay of
    the same record after a reconnect counts once.
    """

    def __init__(self, limit: int = MAX_POISON_RECORDS_PER_MINUTE, clock: Callable[[], float] = time.monotonic) -> None:
        self._limit = limit
        self._clock = clock
        self._failures: dict[str, float] = {}

    def guard(self, handle: Callable[[KafkaRecord], None]) -> Callable[[KafkaRecord], None]:
        def guarded(record: KafkaRecord) -> None:
            try:
                handle(record)
            except PoisonRecordError as exc:
                if self._too_many(record.idempotency_key):
                    raise RuntimeError(f"more than {self._limit} records failed within a minute") from exc
                raise

        return guarded

    def _too_many(self, key: str) -> bool:
        now = self._clock()
        self._failures = {failed: at for failed, at in self._failures.items() if at > now - 60}
        self._failures[key] = now
        return len(self._failures) > self._limit


class Engine:
    def __init__(
        self,
        flows: FlowRegistry,
        connect: Callable[[], tuple[KafkaTransport, Scheduler]],
        evictor: StaleDomainEvictor | None = None,
        store: DragonflyFactStoreAdapter | None = None,
        retry_delay: float = 1.0,
        sweeper: TimeoutSweeper | None = None,
    ) -> None:
        self.flows = flows
        self._connect = connect
        self._retry_delay = retry_delay
        self._evictor = evictor
        self._store = store
        self._sweeper = sweeper
        self._quarantine = Quarantine()
        self._stop = threading.Event()

    @classmethod
    def from_config(cls, config: EngineConfig) -> Engine:
        flows = FlowDirectory(config.flows_dir, refresh_seconds=config.flows_refresh_seconds)
        store = DragonflyFactStoreAdapter(url=config.store_url, timeout=config.store_timeout_seconds)
        transport_config = KafkaTransportConfig(
            bootstrap_servers=config.bootstrap_servers,
            group_id=config.group_id,
            service_names=tuple(sorted(flows.services)),
            common_options=config.kafka_options,
            dead_letter_topic=config.dead_letter_topic,
            metrics_host=config.metrics_host,
            metrics_port=config.metrics_port,
        )

        def connect() -> tuple[KafkaTransport, Scheduler]:
            transport = KafkaTransport(transport_config)
            return transport, Scheduler(flows, store, transport, max_dispatch_bytes=config.max_dispatch_bytes)

        evictor = (
            StaleDomainEvictor(store, ttl=config.evict_after_seconds, check_interval=60.0)
            if config.evict_after_seconds > 0
            else None
        )
        return cls(flows, connect, evictor, store, sweeper=TimeoutSweeper(flows, store))

    def run(self) -> None:
        """Consume until :meth:`stop` is called.

        After a Kafka or store outage the transport is rebuilt and the
        uncommitted records are consumed again; other errors propagate.
        """
        log.info(
            "running flow %s for services %s",
            self.flows.current.version,
            ", ".join(sorted(self.flows.services)),
        )
        if self._evictor is not None:
            self._evictor.start()
        try:
            delay = self._retry_delay
            while not self._stop.is_set():
                started = time.monotonic()
                transport, scheduler = self._connect()
                try:
                    with transport:
                        handle = self._quarantine.guard(scheduler.handle)
                        while not self._stop.is_set():
                            transport.process_batch(handle)
                            if self._sweeper is not None:
                                self._sweeper.sweep(transport)
                except TRANSIENT_ERRORS as exc:
                    if time.monotonic() - started > MAX_RETRY_DELAY:
                        delay = self._retry_delay
                    log.error("%s; reconnecting in %.0f s", exc, delay)
                    self._stop.wait(delay)
                    delay = min(delay * 2, MAX_RETRY_DELAY)
        finally:
            if self._evictor is not None:
                self._evictor.stop()
            if self._store is not None:
                self._store.close()
        log.info("engine stopped")

    def stop(self) -> None:
        self._stop.set()
