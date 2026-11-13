from __future__ import annotations

import unittest
from typing import Any
from unittest.mock import Mock

from confluent_kafka import KafkaException
from engine_support import staged_flow

from thor_engine.engine import Engine
from thor_engine.flow import Flow, FlowRegistry


class FakeTransport:
    def __init__(self, failure: Exception | None, engine: Engine) -> None:
        self._failure = failure
        self._engine = engine
        self.closed = False

    def __enter__(self) -> FakeTransport:
        return self

    def __exit__(self, *_: object) -> None:
        self.closed = True

    def run(self, handler: object, stop: object) -> None:
        if self._failure is not None:
            raise self._failure
        self._engine.stop()


class EngineTests(unittest.TestCase):
    def run_engine(self, *failures: Exception | None) -> list[FakeTransport]:
        transports: list[FakeTransport] = []
        pending = list(failures)

        def connect() -> tuple[Any, Mock]:
            transports.append(FakeTransport(pending.pop(0), engine))
            return transports[-1], Mock()

        flows = FlowRegistry.of([Flow.from_artifact(staged_flow())])
        engine = Engine(flows, connect, store=Mock(), retry_delay=0)
        engine.run()
        return transports

    def test_reconnects_after_a_kafka_outage(self) -> None:
        transports = self.run_engine(KafkaException("broker down"), None)

        self.assertEqual(len(transports), 2)
        self.assertTrue(all(transport.closed for transport in transports))

    def test_other_errors_stop_the_engine(self) -> None:
        with self.assertRaisesRegex(ValueError, "bug"):
            self.run_engine(ValueError("bug"), None)


if __name__ == "__main__":
    unittest.main()
