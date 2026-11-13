"""The engine process: deployed flows, Kafka transport, fact store and scheduler."""

from __future__ import annotations

import logging
import threading
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from thor_engine.flow import Flow, FlowRegistry
from thor_engine.kafka_transport import KafkaTransport, KafkaTransportConfig
from thor_engine.scheduler import DEFAULT_MAX_DISPATCH_BYTES, Scheduler
from thor_engine.store import DragonflyFactStoreAdapter, StaleDomainEvictor


log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class EngineConfig:
    flow_paths: tuple[Path, ...]
    bootstrap_servers: str
    group_id: str
    store_url: str
    kafka_options: Mapping[str, Any] = field(default_factory=dict)
    dead_letter_topic: str | None = None
    metrics_host: str | None = None
    metrics_port: int = 9100
    evict_after_seconds: float = 86_400.0
    max_dispatch_bytes: int = DEFAULT_MAX_DISPATCH_BYTES


class Engine:
    def __init__(
        self,
        flows: FlowRegistry,
        transport: KafkaTransport,
        scheduler: Scheduler,
        evictor: StaleDomainEvictor | None = None,
        store: DragonflyFactStoreAdapter | None = None,
    ) -> None:
        self.flows = flows
        self._transport = transport
        self._scheduler = scheduler
        self._evictor = evictor
        self._store = store
        self._stop = threading.Event()

    @classmethod
    def from_config(cls, config: EngineConfig) -> Engine:
        flows = FlowRegistry.of(Flow.load(path) for path in config.flow_paths)
        store = DragonflyFactStoreAdapter(url=config.store_url)
        transport = KafkaTransport(
            KafkaTransportConfig(
                bootstrap_servers=config.bootstrap_servers,
                group_id=config.group_id,
                service_names=tuple(sorted(flows.services)),
                common_options=config.kafka_options,
                dead_letter_topic=config.dead_letter_topic,
                metrics_host=config.metrics_host,
                metrics_port=config.metrics_port,
            )
        )
        evictor = (
            StaleDomainEvictor(store, ttl=config.evict_after_seconds, check_interval=60.0)
            if config.evict_after_seconds > 0
            else None
        )
        scheduler = Scheduler(flows, store, transport, max_dispatch_bytes=config.max_dispatch_bytes)
        return cls(flows, transport, scheduler, evictor, store)

    def run(self) -> None:
        """Consume until :meth:`stop` is called. Processing errors propagate."""
        log.info(
            "running flow %s for services %s",
            self.flows.current.version,
            ", ".join(sorted(self.flows.services)),
        )
        if self._evictor is not None:
            self._evictor.start()
        try:
            with self._transport:
                self._transport.run(self._scheduler.handle, stop=self._stop.is_set)
        finally:
            if self._evictor is not None:
                self._evictor.stop()
            if self._store is not None:
                self._store.close()
        log.info("engine stopped")

    def stop(self) -> None:
        self._stop.set()

    def deploy(self, path: Path) -> Flow:
        flow = Flow.load(path)
        self.flows.deploy(flow)
        log.info("deployed flow %s from %s", flow.version, path)
        return flow
