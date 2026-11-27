from __future__ import annotations

import unittest
from typing import Any
from unittest.mock import Mock

from confluent_kafka import KafkaException
from engine_support import staged_flow

from thor_engine.engine import Engine, Quarantine
from thor_engine.flow import Flow, FlowRegistry
from thor_engine.kafka_transport import PoisonRecordError


class FakeTransport:
    def __init__(self, failure: Exception | None, engine: Engine) -> None:
        self._failure = failure
        self._engine = engine
        self.closed = False

    def __enter__(self) -> FakeTransport:
        return self

    def __exit__(self, *_: object) -> None:
        self.closed = True

    def process_batch(self, handler: object) -> int:
        if self._failure is not None:
            raise self._failure
        self._engine.stop()
        return 0


class EngineTests(unittest.TestCase):
    def run_engine(self, *failures: Exception | None) -> list[FakeTransport]:
        transports: list[FakeTransport] = []
        pending = list(failures)

        def connect() -> tuple[Any, Mock]:
            transports.append(FakeTransport(pending.pop(0), engine))
            return transports[-1], Mock()

        flows = FlowRegistry.of([Flow.from_artifact(staged_flow())])
        engine = Engine(flows, connect, store=Mock(), retry_delay=0, sweeper=self.sweeper)
        engine.run()
        return transports

    def setUp(self) -> None:
        self.sweeper = Mock()

    def test_sweeps_timeouts_between_batches(self) -> None:
        [transport] = self.run_engine(None)

        self.sweeper.sweep.assert_called_once_with(transport)

    def test_reconnects_after_a_kafka_outage(self) -> None:
        transports = self.run_engine(KafkaException("broker down"), None)

        self.assertEqual(len(transports), 2)
        self.assertTrue(all(transport.closed for transport in transports))

    def test_other_errors_stop_the_engine(self) -> None:
        with self.assertRaisesRegex(ValueError, "bug"):
            self.run_engine(ValueError("bug"), None)


class QuarantineTests(unittest.TestCase):
    def setUp(self) -> None:
        self.now = 0.0
        self.quarantine = Quarantine(limit=2, clock=lambda: self.now)

    def handle(self, key: str, error: Exception | None = None) -> None:
        handle = Mock(side_effect=error or PoisonRecordError("ValueError: bug"))
        self.quarantine.guard(handle)(Mock(idempotency_key=key))

    def test_poison_records_reach_the_transport_and_replays_count_once(self) -> None:
        for key in ("a", "b", "a", "b"):
            with self.assertRaises(PoisonRecordError):
                self.handle(key)

    def test_other_errors_pass_through(self) -> None:
        with self.assertRaisesRegex(ValueError, "bug"):
            self.handle("a", ValueError("bug"))

    def test_too_many_poison_records_a_minute_stop_the_engine(self) -> None:
        for key in ("a", "b"):
            with self.assertRaises(PoisonRecordError):
                self.handle(key)

        with self.assertRaisesRegex(RuntimeError, "more than 2 records"):
            self.handle("c")

        self.now = 60.0
        with self.assertRaises(PoisonRecordError):
            self.handle("d")


if __name__ == "__main__":
    unittest.main()
