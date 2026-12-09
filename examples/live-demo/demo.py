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
from thor_engine.flow import Flow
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
from thor_kfc.catalog import read_catalog
from thor_kfc.parser import parse

HERE = Path(__file__).resolve().parent
BROKER = "127.0.0.1:19092"
STORE = "redis://127.0.0.1:16379"
HOST = "127.0.0.1"
PORT = 8780
URL = f"http://{HOST}:{PORT}"
DEFAULT_SERVICE = "demo_lexical"
CATALOG = (
    {
        "name": "demo_dns",
        "kind": "collector",
        "description": "Returns a documentation IP selected by ipv6, plus a fixture TTL.",
    },
    {
        "name": "demo_registration",
        "kind": "collector",
        "description": "Returns the fixture registration age.",
    },
    {
        "name": DEFAULT_SERVICE,
        "kind": "classifier",
        "description": "Returns a configurable lexical score.",
    },
    {
        "name": "demo_page",
        "kind": "collector",
        "description": "Returns synthetic page features after DNS, using the configured page_title.",
    },
    {
        "name": "demo_context",
        "kind": "classifier",
        "description": "Returns a score after page and registration facts.",
    },
)
FIXTURES: dict[str, dict[str, Any]] = {
    "demo_dns": {"addresses": ["192.0.2.10"], "ttl": 300},
    "demo_registration": {"age_days": 180},
    DEFAULT_SERVICE: {"lex_score": 0.25},
    "demo_page": {"title": "Synthetic example page", "has_login_form": False},
    "demo_context": {"context_score": 0.35},
}
SCORE_FIELDS = {DEFAULT_SERVICE: "lex_score", "demo_context": "context_score"}
DISPATCH_TOPICS = tuple(f"{DISPATCH_TOPIC_PREFIX}{service}" for service in FIXTURES)
RESULT_TOPICS = tuple(f"{RESULT_TOPIC_PREFIX}{service}" for service in FIXTURES)
TOPICS = (ENLIST_TOPIC, *DISPATCH_TOPICS, *RESULT_TOPICS, FINISH_TOPIC)
MAX_SOURCE_BYTES = 12_288
MAX_WAIT = 25
DOMAIN = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*\.example")
SCENARIOS = ("success", "no-result", "timeout")
EVENT_ORDER = {
    kind: i for i, kind in enumerate(("domain.enlist", "service.dispatch", "service.result", "domain.finish"))
}


def run_domain(domain: str, run_id: str) -> str:
    """Assign a fresh key for each run because THOR intentionally ignores duplicate enlist."""
    domain = domain.strip().lower()
    if len(domain) > 230 or not DOMAIN.fullmatch(domain):
        raise ValueError("Use a synthetic domain such as demo.example.")
    return f"run-{run_id.split('-')[0]}.{domain}"


def mock_result(dispatch: Envelope, scenario: str, score: float | None = None) -> Envelope | None:
    if scenario == "timeout":
        return None  # The engine's sweeper, not the mock, issues the actual timeout.
    data = dispatch.data
    service = data["service"]
    success = scenario == "success"
    facts = dict(FIXTURES[service]) if success else {}
    if success:
        args = data["args"]
        if service == "demo_dns" and args.get("ipv6") is True:
            facts["addresses"] = ["2001:db8::10"]
        elif service == "demo_page":
            facts["title"] = args.get("page_title", facts["title"])
        elif service in SCORE_FIELDS and score is not None:
            facts[SCORE_FIELDS[service]] = score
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
            "service": service,
            "outcome": "success" if success else "skip",
            "facts": facts,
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
    service: str
    flow: Flow
    started: float = field(default_factory=time.monotonic)
    events: dict[str, dict[str, Any]] = field(default_factory=dict)
    store: dict[str, Any] | None = None
    error: str | None = None

    @property
    def finished(self) -> bool:
        # Kafka can deliver records from separate topics in a different order.
        # The fact store tells us which nodes actually ran; early halt and
        # dependency skips must not require dispatches that never existed.
        if self.store is None:
            return False
        records = {
            (event["message"]["type"], event["message"]["data"].get("node_id")) for event in self.events.values()
        }
        required = {("domain.enlist", None), ("domain.finish", None)}
        for node_id, settlement in self.store["settled"].items():
            if node_id not in self.flow.nodes or self.flow.nodes[node_id].kind != "task":
                continue
            if settlement["status"] == "running" or "attempts" in settlement:
                required.add(("service.dispatch", node_id))
            if "attempts" in settlement:
                required.add(("service.result", node_id))
        return required <= records

    def expire(self) -> None:
        if not self.finished and not self.error and time.monotonic() - self.started > MAX_WAIT:
            self.error = "Timed out waiting for all Kafka records. Check the demo terminal."


class Demo:
    def __init__(self, flows: Path, use_mock: bool) -> None:
        self.flows = flows
        self.catalog_source = (HERE / "catalog.kdl").read_text(encoding="utf-8")
        self.default_source = (HERE / "flow.kdl").read_text(encoding="utf-8")
        self.source = self.default_source
        self.artifact, self.flow = self.compile(self.source)
        tasks = {node.service: node for node in self.flow.nodes.values() if node.kind == "task"}
        if tasks.keys() != FIXTURES.keys() or tasks.keys() != {entry["name"] for entry in CATALOG}:
            raise ValueError("The starter flow must provision every demo catalog service.")
        declared = read_catalog(parse(self.catalog_source, "catalog.kdl"))
        # The catalogue describes only service prerequisites; the compiled
        # wait_for_facts also contains gate markers added by KFC for this flow.
        self.catalog = tuple(
            {
                **entry,
                "requires": list(declared[entry["name"]].requires),
                "produces": list(tasks[entry["name"]].outputs),
                "arguments": dict(tasks[entry["name"]].accepted_args or {}),
            }
            for entry in CATALOG
        )
        self.deploy(self.artifact)
        self.use_mock = use_mock
        self.lock = threading.Lock()
        self.stopping = threading.Event()
        self.current: Run | None = None
        self.failure: str | None = None
        self.enlist_producer = producer()

    def compile(self, source: str) -> tuple[dict[str, Any], Flow]:
        if not source.strip() or len(source.encode()) > MAX_SOURCE_BYTES:
            raise ValueError("Enter a nonempty KFC flow smaller than 12 KiB.")
        try:
            artifact = compile_flow(source, self.catalog_source, flow_path="flow.kdl", catalog_path="catalog.kdl")
        except RecursionError as exc:
            raise ValueError("The flow is too deeply nested for the demo.") from exc
        flow = Flow.from_artifact(artifact)  # Reject compiler features the current runtime cannot execute.
        if not flow.services:
            raise ValueError("Include at least one task from the demo catalog.")
        if len(flow.nodes) > 16:
            raise ValueError("Use at most 16 graph nodes in the demo.")
        return artifact, flow

    def deploy(self, artifact: dict[str, Any]) -> None:
        payload = json.dumps(artifact)
        path = self.flows / f"{artifact['version']}.json"
        # Engine reads complete artifacts at enlist. Keep past versions in
        # this disposable registry so existing domains remain pinned to them.
        staging = self.flows / "next.tmp"
        if not path.exists():
            staging.write_text(payload, encoding="utf-8")
            staging.replace(path)
        staging.write_text(payload, encoding="utf-8")
        staging.replace(self.flows / "current.json")

    def require_idle(self) -> None:
        if self.current is not None:
            self.current.expire()
            if not self.current.finished and not self.current.error:
                raise RuntimeError("The previous run is still in progress.")

    def set_source(self, source: Any) -> dict[str, Any]:
        if not isinstance(source, str):
            raise ValueError("Supply the edited KFC flow as source.")
        with self.lock:
            self.require_idle()
            artifact, flow = self.compile(source)
            self.deploy(artifact)
            self.source, self.artifact, self.flow = source, artifact, flow
            return self.flow_config()

    def default_service(self) -> str:
        return next(
            (service for service in SCORE_FIELDS if service in self.flow.services),
            next(service for service in FIXTURES if service in self.flow.services),
        )

    def flow_config(self) -> dict[str, Any]:
        return {
            "flow": self.artifact,
            "mock": self.use_mock,
            "source": self.source,
            "defaultSource": self.default_source,
            "catalog": self.catalog,
            "defaultService": self.default_service(),
        }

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
        synthetic_domain = run_domain(domain, run_id)
        with self.lock:
            if self.failure:
                raise RuntimeError(self.failure)
            self.require_idle()
            service = body.get("service", self.default_service())
            if not isinstance(service, str) or service not in self.flow.services:
                raise ValueError("Select an active service from the compiled flow.")
            run = Run(run_id, synthetic_domain, scenario, float(score), service, self.flow)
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
                "flowVersion": run.flow.version,
                "events": sorted(
                    run.events.values(),
                    key=lambda event: (
                        event["message"]["occurred_at"],
                        EVENT_ORDER[event["message"]["type"]],
                        event["key"],
                    ),
                ),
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

    def record(self, store: DragonflyFactStoreAdapter, topic: str, key: str, envelope: Envelope) -> None:
        with self.lock:
            run = self.current
            if run is None or (run.id, run.domain) != (envelope.correlation_id, envelope.domain):
                return
            if topic == FINISH_TOPIC:
                run.store = store.get_domain_document(envelope.domain)
            run.events.setdefault(key, {"key": key, "topic": topic, "message": envelope.as_dict()})

    def respond(self) -> None:
        mock_producer = producer()

        def mock(_topic: str, _key: str, dispatch: Envelope) -> None:
            with self.lock:
                run = self.current
                if run is None or (run.id, run.domain) != (dispatch.correlation_id, dispatch.domain):
                    return
            controlled = run.service == dispatch.data["service"]
            result = mock_result(dispatch, run.scenario if controlled else "success", run.score if controlled else None)
            if result is not None and not self.stopping.wait(0.45):
                publish(mock_producer, f"{RESULT_TOPIC_PREFIX}{dispatch.data['service']}", result)

        self.consume(DISPATCH_TOPICS, "mock", mock)

    def consume(self, topics: tuple[str, ...], group: str, callback: Callable[[str, str, Envelope], None]) -> None:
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
                        key = f"{topic}:{message.partition()}:{message.offset()}"
                        callback(topic, key, Envelope.from_json_bytes(message.value()))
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
            with self.demo.lock:
                config = self.demo.flow_config()
            self.json_reply(config)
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
        if self.path not in {"/api/runs", "/api/compile"}:
            self.json_reply({"error": "Not found."}, HTTPStatus.NOT_FOUND)
            return
        if self.headers.get("Origin") != URL or self.headers.get_content_type() != "application/json":
            self.json_reply({"error": "Only the local demo UI can submit changes."}, HTTPStatus.FORBIDDEN)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            limit = 2048 if self.path == "/api/runs" else MAX_SOURCE_BYTES * 6 + 512
            if not 0 < length <= limit:
                raise ValueError("Invalid request length.")
            body = json.loads(self.rfile.read(length))
            if not isinstance(body, dict):
                raise ValueError("Request must be a JSON object.")
            if self.path == "/api/compile":
                result = self.demo.set_source(body.get("source"))
                http_status = HTTPStatus.OK
            else:
                result = {"id": self.demo.start(body)}
                http_status = HTTPStatus.ACCEPTED
        except ValueError as exc:
            self.json_reply({"error": str(exc)}, HTTPStatus.BAD_REQUEST)
        except RuntimeError as exc:
            self.json_reply({"error": str(exc)}, HTTPStatus.CONFLICT)
        else:
            self.json_reply(result, http_status)

    def log_message(self, _format: str, *_args: Any) -> None:
        pass  # The repeated UI polls would drown out actual engine logs.


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-mock", action="store_true", help="Leave dispatches unanswered for a compatible adapter.")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    with TemporaryDirectory(prefix="thor-v1-demo-") as directory:
        flows = Path(directory)
        demo = Demo(flows, not args.no_mock)
        with ThreadingHTTPServer((HOST, PORT), partial(Handler, demo=demo)) as server:
            admin = AdminClient({"bootstrap.servers": BROKER})
            for future in admin.create_topics([NewTopic(topic, 1, 1) for topic in TOPICS]).values():
                future.result(timeout=10)
            engine = Engine.from_config(
                EngineConfig(flows, BROKER, "thor-live-demo-engine", STORE, flows_refresh_seconds=0)
            )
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
