"""Loopback-only UI for one live THOR flow; use ./run.sh to start its disposable broker and store."""

from __future__ import annotations

import argparse
import json
import logging
import re
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from thor_engine.engine import Engine, EngineConfig
from thor_engine.kafka_transport import (
    DISPATCH_TOPIC_PREFIX,
    ENLIST_TOPIC,
    FINISH_TOPIC,
    PARTITIONER,
    RESULT_TOPIC_PREFIX,
    Envelope,
    utc_timestamp,
)
from thor_engine.store import DragonflyFactStoreAdapter
from thor_kfc import compile_flow

HERE = Path(__file__).resolve().parent
BROKER = "127.0.0.1:19092"
STORE = "redis://127.0.0.1:16379"
HOST = "127.0.0.1"
PORT = 8780
URL = f"http://{HOST}:{PORT}"
SERVICE = "demo_lexical"
DISPATCH = DISPATCH_TOPIC_PREFIX + SERVICE
RESULT = RESULT_TOPIC_PREFIX + SERVICE
TOPICS = (ENLIST_TOPIC, DISPATCH, RESULT, FINISH_TOPIC)
MAX_WAIT = 25
DOMAIN = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*\.example")
SCENARIOS = ("success", "no-result", "timeout")


def run_domain(domain: str, run_id: str) -> str:
    """Assign a fresh key for each run because THOR intentionally ignores duplicate enlist."""
    domain = domain.strip().lower()
    if len(domain) > 230 or not DOMAIN.fullmatch(domain):
        raise ValueError("Use a synthetic domain such as demo.example.")
    return f"run-{run_id.split('-')[0]}.{domain}"


def mock_result(dispatch: Envelope, scenario: str, score: float) -> Envelope | None:
    if scenario == "timeout":
        return None  # The engine's sweeper, not the mock, issues the actual timeout.
    data = dispatch.data
    success = scenario == "success"
    return Envelope(
        id=f"{dispatch.id}-mock",
        type="service.result",
        schema_version=1,
        correlation_id=dispatch.correlation_id,
        domain=dispatch.domain,
        occurred_at=utc_timestamp(),
        data={
            "node_id": data["node_id"],
            "index_path": data["index_path"],
            "flow_version": data["flow_version"],
            "service": data["service"],
            "outcome": "success" if success else "skip",
            "facts": {"lex_score": score} if success else {},
            "error": None,
            "attempts": 1,
        },
    )


def publish(producer: Producer, topic: str, envelope: Envelope) -> None:
    errors: list[str] = []

    def delivered(error: Any, _message: Any) -> None:
        if error is not None:
            errors.append(str(error))

    producer.produce(
        topic,
        key=envelope.domain.encode(),
        value=envelope.to_json_bytes(),
        headers=[("correlation_id", envelope.correlation_id.encode())],
        on_delivery=delivered,
    )
    pending = producer.flush(3)
    if pending or errors:
        raise RuntimeError(f"Kafka did not acknowledge {topic}: {'; '.join(errors) or 'timed out'}")


def producer() -> Producer:
    return Producer({"bootstrap.servers": BROKER, "partitioner": PARTITIONER, "delivery.timeout.ms": 3000})


@dataclass
class Run:
    id: str
    domain: str
    scenario: str
    score: float
    started: float = field(default_factory=time.monotonic)
    events: dict[str, dict[str, Any]] = field(default_factory=dict)
    store: dict[str, Any] | None = None
    error: str | None = None

    @property
    def finished(self) -> bool:
        # The observer may read the finish topic before the result topic.
        return all(topic in self.events for topic in TOPICS)

    def expire(self) -> None:
        if not self.finished and not self.error and time.monotonic() - self.started > MAX_WAIT:
            self.error = "Timed out waiting for all Kafka records. Check the demo terminal."


class Demo:
    def __init__(self, artifact: dict[str, Any], use_mock: bool) -> None:
        self.artifact = artifact
        self.use_mock = use_mock
        self.lock = threading.Lock()
        self.stopping = threading.Event()
        self.current: Run | None = None
        self.failure: str | None = None
        self.enlist_producer = producer()

    def start(self, body: dict[str, Any]) -> str:
        scenario = body.get("scenario")
        domain = body.get("domain")
        score = body.get("score")
        if not isinstance(domain, str) or scenario not in SCENARIOS:
            raise ValueError("Supply a synthetic domain and a supported scenario.")
        if not self.use_mock and scenario != "success":
            raise ValueError("Mock controls are disabled when using an external adapter.")
        if not isinstance(score, (int, float)) or isinstance(score, bool) or not 0 <= score <= 1:
            raise ValueError("Score must be a number from 0 to 1.")
        run_id = str(uuid.uuid4())
        run = Run(run_id, run_domain(domain, run_id), scenario, float(score))
        with self.lock:
            if self.failure:
                raise RuntimeError(self.failure)
            if self.current is not None:
                self.current.expire()
                if not self.current.finished and not self.current.error:
                    raise RuntimeError("The previous run is still in progress.")
            self.current = run
        try:
            publish(
                self.enlist_producer,
                ENLIST_TOPIC,
                Envelope(
                    id=run_id,
                    type="domain.enlist",
                    schema_version=1,
                    correlation_id=run_id,
                    domain=run.domain,
                    occurred_at=utc_timestamp(),
                    data={"origin": "demo:synthetic", "args": {}},
                ),
            )
        except RuntimeError as exc:
            with self.lock:
                run.error = str(exc)
            raise
        return run_id

    def snapshot(self, run_id: str) -> dict[str, Any] | None:
        with self.lock:
            run = self.current
            if run is None or run.id != run_id:
                return None
            run.expire()
            return {
                "domain": run.domain,
                "events": [run.events[topic] for topic in TOPICS if topic in run.events],
                "finished": run.finished,
                "error": run.error or self.failure,
                "store": run.store,
            }

    def observe(self) -> None:
        store = DragonflyFactStoreAdapter(url=STORE, timeout=3)
        try:
            self.consume(TOPICS, "observer", partial(self.record, store))
        finally:
            store.close()

    def record(self, store: DragonflyFactStoreAdapter, topic: str, envelope: Envelope) -> None:
        with self.lock:
            run = self.current
            if run is None or (run.id, run.domain) != (envelope.correlation_id, envelope.domain):
                return
            if topic == FINISH_TOPIC:
                run.store = store.get_domain_document(envelope.domain)
            run.events.setdefault(topic, {"topic": topic, "message": envelope.as_dict()})

    def respond(self) -> None:
        mock_producer = producer()

        def mock(_topic: str, dispatch: Envelope) -> None:
            with self.lock:
                run = self.current
                if run is None or (run.id, run.domain) != (dispatch.correlation_id, dispatch.domain):
                    return
            result = mock_result(dispatch, run.scenario, run.score)
            if result is not None and not self.stopping.wait(0.7):
                publish(mock_producer, RESULT, result)

        self.consume((DISPATCH,), "mock", mock)

    def consume(self, topics: tuple[str, ...], group: str, callback: Callable[[str, Envelope], None]) -> None:
        consumer = Consumer(
            {
                "bootstrap.servers": BROKER,
                "group.id": f"thor-live-demo-{group}",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        consumer.subscribe(list(topics))
        try:
            while not self.stopping.is_set():
                message = consumer.poll(0.25)
                if message is not None:
                    if error := message.error():
                        raise RuntimeError(str(error))
                    topic = message.topic()
                    if topic is not None:
                        callback(topic, Envelope.from_json_bytes(message.value()))
        finally:
            consumer.close()

    def worker(self, target: Callable[[], None]) -> threading.Thread:
        def watch() -> None:
            try:
                target()
            except Exception:
                logging.exception("Demo worker failed")
            if not self.stopping.is_set():
                with self.lock:
                    self.failure = "A demo worker stopped. Check the demo terminal and restart the demo."

        thread = threading.Thread(target=watch, name=target.__name__, daemon=True)
        thread.start()
        return thread


class Handler(BaseHTTPRequestHandler):
    def __init__(self, *args: Any, demo: Demo) -> None:
        self.demo = demo
        super().__init__(*args)

    def setup(self) -> None:
        self.request.settimeout(4)
        super().setup()

    def reply(self, body: bytes, content_type: str, status: HTTPStatus = HTTPStatus.OK) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        self.end_headers()
        self.wfile.write(body)

    def json_reply(self, value: Any, status: HTTPStatus = HTTPStatus.OK) -> None:
        self.reply(json.dumps(value).encode(), "application/json", status)

    def valid_host(self) -> bool:
        if self.headers.get("Host") == f"{HOST}:{PORT}":
            return True
        self.json_reply({"error": f"Open {URL} directly."}, HTTPStatus.FORBIDDEN)
        return False

    def do_GET(self) -> None:
        if not self.valid_host():
            return
        assets = {
            "/": ("index.html", "text/html"),
            "/style.css": ("style.css", "text/css"),
            "/app.js": ("app.js", "text/javascript"),
        }
        if self.path in assets:
            file, kind = assets[self.path]
            self.reply((HERE / file).read_bytes(), f"{kind}; charset=utf-8")
        elif self.path == "/api/flow":
            self.json_reply({"flow": self.demo.artifact, "mock": self.demo.use_mock})
        elif self.path.startswith("/api/runs/"):
            snapshot = self.demo.snapshot(self.path.removeprefix("/api/runs/"))
            if snapshot is None:
                self.json_reply({"error": "Run not found."}, HTTPStatus.NOT_FOUND)
            else:
                self.json_reply(snapshot)
        else:
            self.json_reply({"error": "Not found."}, HTTPStatus.NOT_FOUND)

    def do_POST(self) -> None:
        if not self.valid_host():
            return
        if self.path != "/api/runs":
            self.json_reply({"error": "Not found."}, HTTPStatus.NOT_FOUND)
            return
        if self.headers.get("Origin") != URL or self.headers.get_content_type() != "application/json":
            self.json_reply({"error": "Only the local demo UI can submit a run."}, HTTPStatus.FORBIDDEN)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 0 < length <= 2048:
                raise ValueError("Invalid request length.")
            body = json.loads(self.rfile.read(length))
            if not isinstance(body, dict):
                raise ValueError("Request must be a JSON object.")
            run_id = self.demo.start(body)
        except (ValueError, UnicodeError) as exc:
            self.json_reply({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
        except RuntimeError as exc:
            self.json_reply({"error": str(exc)}, HTTPStatus.CONFLICT)
        else:
            self.json_reply({"id": run_id}, HTTPStatus.ACCEPTED)

    def log_message(self, _format: str, *_args: Any) -> None:
        pass  # The repeated UI polls would drown out actual engine logs.


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-mock", action="store_true", help="Leave dispatches unanswered for a compatible adapter.")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    artifact = compile_flow((HERE / "flow.kdl").read_text(), (HERE / "catalog.kdl").read_text())
    with TemporaryDirectory(prefix="thor-v1-demo-") as directory:
        flows = Path(directory)
        (flows / "current.json").write_text(json.dumps(artifact), encoding="utf-8")
        demo = Demo(artifact, not args.no_mock)
        with ThreadingHTTPServer((HOST, PORT), partial(Handler, demo=demo)) as server:
            admin = AdminClient({"bootstrap.servers": BROKER})
            for future in admin.create_topics([NewTopic(topic, 1, 1) for topic in TOPICS]).values():
                future.result(timeout=10)
            engine = Engine.from_config(EngineConfig(flows, BROKER, "thor-live-demo-engine", STORE))
            threads = [demo.worker(engine.run), demo.worker(demo.observe)]
            if demo.use_mock:
                threads.append(demo.worker(demo.respond))
            print(f"Live THOR V1 demo: {URL} (Ctrl-C to stop)", flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
            finally:
                demo.stopping.set()
                engine.stop()
                for thread in threads:
                    thread.join(timeout=5)


if __name__ == "__main__":
    main()
