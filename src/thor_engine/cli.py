"""Command line entry point: ``thor-engine FLOWS_DIR``."""

from __future__ import annotations

import argparse
import logging
import os
import signal
from pathlib import Path

from thor_engine.engine import Engine, EngineConfig
from thor_engine.scheduler import DEFAULT_MAX_DISPATCH_BYTES, UnknownFlowVersion
from thor_engine.store.exceptions import FactStoreError

log = logging.getLogger("thor_engine")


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
    parser = _parser()
    args = parser.parse_args(argv)
    if args.flows_dir is None:
        parser.error("FLOWS_DIR or THOR_FLOWS_DIR is required")
    logging.basicConfig(level=args.log_level, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        engine = Engine.from_config(
            EngineConfig(
                flows_dir=args.flows_dir,
                bootstrap_servers=args.bootstrap_servers,
                group_id=args.group_id,
                store_url=args.store_url,
                store_timeout_seconds=args.store_timeout,
                kafka_options=read_properties(args.kafka_config) if args.kafka_config else {},
                dead_letter_topic=args.dead_letter_topic,
                metrics_host=args.metrics_host,
                metrics_port=args.metrics_port,
                evict_after_seconds=args.evict_after,
                max_dispatch_bytes=args.max_dispatch_bytes,
                flows_refresh_seconds=args.flows_refresh,
            )
        )
    except (OSError, ValueError, FactStoreError) as exc:
        log.error("%s", exc)
        return 2

    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: engine.stop())
    try:
        engine.run()
    except UnknownFlowVersion as exc:
        log.critical("%s", exc)
        return 1
    return 0


def _parser() -> argparse.ArgumentParser:
    env = os.environ.get
    parser = argparse.ArgumentParser(prog="thor-engine", description="THOR V1 orchestration engine")
    parser.add_argument(
        "flows_dir",
        type=Path,
        nargs="?",
        default=env("THOR_FLOWS_DIR"),
        metavar="FLOWS_DIR",
        help="directory with the compiled flow artifacts, shared by all engine instances; "
        "current.json selects the flow for new domains",
    )
    parser.add_argument(
        "--flows-refresh",
        type=float,
        default=env("THOR_FLOWS_REFRESH_SECONDS", "10"),
        help="seconds between checks of the flow directory",
    )
    parser.add_argument("--bootstrap-servers", default=env("THOR_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--group-id", default=env("THOR_KAFKA_GROUP_ID", "thor-engine"))
    parser.add_argument(
        "--kafka-config",
        type=Path,
        default=env("THOR_KAFKA_CONFIG"),
        help="librdkafka properties file, e.g. security.protocol, sasl.*, ssl.*",
    )
    parser.add_argument(
        "--dead-letter-topic",
        default=env("THOR_KAFKA_DEAD_LETTER_TOPIC"),
        help="topic for records that break the message contract or fail for good; without it they stop the engine",
    )
    parser.add_argument("--store-url", default=env("THOR_STORE_URL", "redis://localhost:6379"))
    parser.add_argument(
        "--store-timeout",
        type=float,
        default=env("THOR_STORE_TIMEOUT_SECONDS", "5"),
        help="seconds to wait for the store before the record is retried",
    )
    parser.add_argument(
        "--evict-after",
        type=float,
        default=env("THOR_EVICT_AFTER_SECONDS", "86400"),
        help="seconds a finished domain stays in the store; 0 keeps it forever",
    )
    parser.add_argument(
        "--max-dispatch-bytes",
        type=int,
        default=env("THOR_MAX_DISPATCH_BYTES", str(DEFAULT_MAX_DISPATCH_BYTES)),
        help="a task whose dispatch would be larger is failed instead of sent",
    )
    parser.add_argument("--metrics-host", default=env("THOR_METRICS_HOST"), help="serve /metrics on this address")
    parser.add_argument("--metrics-port", type=int, default=env("THOR_METRICS_PORT", "9100"))
    parser.add_argument(
        "--log-level",
        default=env("THOR_LOG_LEVEL", "INFO"),
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
    )
    return parser
