"""Command line entry point: ``thor-engine FLOW [FLOW ...]``."""

from __future__ import annotations

import argparse
import logging
import os
import signal
import sys
import threading
from pathlib import Path

from thor_engine.engine import Engine, EngineConfig
from thor_engine.scheduler import DEFAULT_MAX_DISPATCH_BYTES
from thor_engine.store.exceptions import FactStoreError


log = logging.getLogger("thor_engine")


class Console:
    """Operator commands read from stdin while the engine runs."""

    HELP = "commands: deploy PATH | versions | quit"

    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def run(self) -> None:
        for line in sys.stdin:
            command, *args = line.split() or [""]
            if command in ("quit", "exit"):
                self._engine.stop()
                return
            if command == "deploy" and len(args) == 1:
                self._deploy(Path(args[0]))
            elif command == "versions":
                self._versions()
            elif command:
                print(self.HELP, flush=True)

    def _deploy(self, path: Path) -> None:
        try:
            flow = self._engine.deploy(path)
        except ValueError as exc:
            print(f"deploy failed: {exc}", flush=True)
        else:
            print(f"current flow is {flow.version}", flush=True)

    def _versions(self) -> None:
        current = self._engine.flows.current.version
        for version in self._engine.flows.versions():
            print(f"{'*' if version == current else ' '} {version}", flush=True)


def read_properties(path: Path) -> dict[str, str]:
    """librdkafka settings from a ``key=value`` file, keeping credentials off the command line."""
    options = {}
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, separator, value = line.partition("=")
        if not separator:
            raise ValueError(f"{path}:{number}: expected key=value")
        options[key.strip()] = value.strip()
    return options


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    logging.basicConfig(level=args.log_level, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        engine = Engine.from_config(
            EngineConfig(
                flow_paths=tuple(args.flows),
                bootstrap_servers=args.bootstrap_servers,
                group_id=args.group_id,
                store_url=args.store_url,
                kafka_options=read_properties(args.kafka_config) if args.kafka_config else {},
                dead_letter_topic=args.dead_letter_topic,
                metrics_host=args.metrics_host,
                metrics_port=args.metrics_port,
                evict_after_seconds=args.evict_after,
                max_dispatch_bytes=args.max_dispatch_bytes,
            )
        )
    except (OSError, ValueError, FactStoreError) as exc:
        log.error("%s", exc)
        return 2

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: engine.stop())
    threading.Thread(target=Console(engine).run, name="console", daemon=True).start()
    engine.run()
    return 0


def _parser() -> argparse.ArgumentParser:
    env = os.environ.get
    parser = argparse.ArgumentParser(prog="thor-engine", description="THOR V1 orchestration engine")
    parser.add_argument(
        "flows", nargs="+", type=Path, metavar="FLOW",
        help="compiled flow.json artifacts, every version with live domains; the last one is current",
    )
    parser.add_argument("--bootstrap-servers", default=env("THOR_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--group-id", default=env("THOR_KAFKA_GROUP_ID", "thor-engine"))
    parser.add_argument(
        "--kafka-config", type=Path, default=env("THOR_KAFKA_CONFIG"),
        help="librdkafka properties file, e.g. security.protocol, sasl.*, ssl.*",
    )
    parser.add_argument(
        "--dead-letter-topic", default=env("THOR_KAFKA_DEAD_LETTER_TOPIC"),
        help="topic for records that break the message contract; without it they stop the engine",
    )
    parser.add_argument("--store-url", default=env("THOR_STORE_URL", "redis://localhost:6379"))
    parser.add_argument(
        "--evict-after", type=float, default=float(env("THOR_EVICT_AFTER_SECONDS", "86400")),
        help="seconds a finished domain stays in the store; 0 keeps it forever",
    )
    parser.add_argument(
        "--max-dispatch-bytes", type=int,
        default=int(env("THOR_MAX_DISPATCH_BYTES", str(DEFAULT_MAX_DISPATCH_BYTES))),
        help="a task whose dispatch would be larger is failed instead of sent",
    )
    parser.add_argument("--metrics-host", default=env("THOR_METRICS_HOST"), help="serve /metrics on this address")
    parser.add_argument("--metrics-port", type=int, default=int(env("THOR_METRICS_PORT", "9100")))
    parser.add_argument(
        "--log-level", default=env("THOR_LOG_LEVEL", "INFO"),
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
    )
    return parser
