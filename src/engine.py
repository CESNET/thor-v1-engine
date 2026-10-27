""" Orchestrator core and event loop for THOR engine V1 (name still undecided :D)
TODO: add a brief overview of this file and the inner workings of the engine

Author: Alex Petras (Alex.Petras@cesnet.cz)
"""

import asyncio
import json
import sys
from collections import deque
from dataclasses import dataclass, field

from pathlib import Path
from typing import Any

from kafka_transport import Envelope, KafkaRecord, KafkaTransport, KafkaTransportConfig

KAFKA_SERVER = "localhost:9092"

class DeploymentRegister:
    def __init__(self, root: Path):
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)
        self.payload: tuple[str, Any] = ()

    def _path(self, version: str) -> Path:
        return self.root / f"{version}.json"

    def deploy(self, artifact: dict, alias: str) -> str:
        version = artifact.get("version")

        if not isinstance(version, str):
            raise ValueError(f"Invalid version")

        payload = (alias, artifact)
        #self._path(version).write_text(json.dumps(payload, sort_keys=True))
        self.payload = payload
        return version

    def load(self, version: str) -> dict:
        return json.loads(self._path(version).read_text())


class ArtifactLoader:
    def __init__(self, register: DeploymentRegister):
        self.register = register
        self._cache: dict[str, dict] = {}

    def load(self, artifact: dict[str, Any]) -> dict:
        if artifact["version"] not in self._cache:
            self._cache[artifact["version"]] = artifact
        return self._cache[artifact["version"]]


    def list_versions(self):
        #for p in self.root.glob("*.json"):
        #    data = json.loads(p.read_text())
        #    yield p.stem, data["alias"]
        #print("TODO!!")
        print(self._cache)

class ShutdownRequested(Exception):
    pass


@dataclass
class DomainState:
    facts: dict[str, Any] = field(default_factory=dict)
    available_facts: set[str] = field(default_factory=set)
    dispatched_nodes: set[str] = field(default_factory=set)
    settled_nodes: set[str] = field(default_factory=set)


def store_fact(domain_state: DomainState, key: str, value: Any) -> bool:
    if key in domain_state.facts:
        print(f"Fact '{key}' already exists; ignoring duplicate result")
        return False

    domain_state.facts[key] = value
    domain_state.available_facts.add(key)
    print(f"Saved key '{key}' with value='{value}' to the fact store")
    return True


def dispatch_node(
    node: Any,
    schema_version: int,
    correlation_id: str,
    domain: str,
    occurred_at: str,
    flow_version: str,
    transport: KafkaTransport,
    domain_state: DomainState,
) -> None:
    try:
        facts = {}
        for fact in node["wait_for_facts"]:
            facts[fact] = domain_state.facts[fact]

        message = Envelope(
            id=node["id"],
            type="service.dispatch",
            schema_version=schema_version,
            correlation_id=correlation_id,
            domain=domain,
            occurred_at=occurred_at,
            data={
                "node_id": node["id"],
                "service": node["id"].split(":")[-1],
                "flow_version": flow_version,
                "args": {},
                "facts": facts,
            },
        )
        transport.publish_dispatch(message)
        print(f"Dispatched node '{node['id']}'")
        print(message.to_json_bytes().decode("utf-8"))
    except Exception as e:
        print(e)
    pass

def check_for_nodes_ready_to_be_dispatched(
    fact: str,
    graph: dict[str, Any],
    available_facts: set[str],
    dispatched_nodes: set[str],
    message: Envelope,
    transport: KafkaTransport,
    domain_state: DomainState,
) -> None:
    node_by_id = {node["id"]: node for node in graph["nodes"]}
    for node_id in graph.get("triggers", {}).get(fact, []):
        node = node_by_id[node_id]
        if (
            node["kind"] != "task"
            or node_id in dispatched_nodes
            or not all(required in available_facts for required in node["wait_for_facts"])
            or node["wait_for_settled"]
        ):
            continue

        print(f"dispatching node {node_id}")
        dispatch_node(
            node,
            graph["schema_version"],
            message.correlation_id,
            message.domain,
            message.occurred_at,
            graph["version"],
            transport,
            domain_state,
        )
        dispatched_nodes.add(node_id)


def scheduler(
    record: KafkaRecord,
    graph: dict[str, Any],
    transport: KafkaTransport,
    domains: dict[str, DomainState],
) -> None:
    """The pure scheduler function"""
    msg = record.envelope
    if msg.type == "domain.enlist":
        domain_state = domains.setdefault(msg.domain, DomainState())
        fact_events = deque()

        store_base_facts(msg, graph["version"], domain_state)
        fact_events.extend(domain_state.available_facts)

        while fact_events:
            fact = fact_events.popleft()
            check_for_nodes_ready_to_be_dispatched(
                fact,
                graph,
                domain_state.available_facts,
                domain_state.dispatched_nodes,
                msg,
                transport,
                domain_state,
            )
        #print(f"finished domain '{msg.domain}' should now print the verdict - not implemented yet")
        return
    if msg.type == "service.result":
        domain_state = domains.get(msg.domain)
        if domain_state is None:
            print(f"Result for unknown domain '{msg.domain}'; ignoring")
            return

        node_id = msg.data["node_id"]
        if node_id in domain_state.settled_nodes:
            print(f"Duplicate result for node '{node_id}'; ignoring")
            return

        fact_events = deque()
        for key, value in msg.data["facts"].items():
            if store_fact(domain_state, key, value):
                fact_events.append(key)

        domain_state.settled_nodes.add(node_id)
        while fact_events:
            fact = fact_events.popleft()
            check_for_nodes_ready_to_be_dispatched(
                fact,
                graph,
                domain_state.available_facts,
                domain_state.dispatched_nodes,
                msg,
                transport,
                domain_state,
            )
        return


def store_base_facts(message: Envelope, version: str, domain_state: DomainState) -> None:
    store_fact(domain_state, "dn", message.domain)
    store_fact(domain_state, "origin", message.data["origin"])
    store_fact(domain_state, "args", message.data["args"])
    store_fact(domain_state, "enlisted_at", message.occurred_at)
    store_fact(domain_state, "flow_version", version)


class Engine:

    def __init__(self):
        self.running = True
        dr = DeploymentRegister(Path("."))
        self.loader = ArtifactLoader(dr)
        self.domains: dict[str, DomainState] = {}
        self.transport = KafkaTransport(
            KafkaTransportConfig(
                bootstrap_servers=KAFKA_SERVER,
                group_id="thor-engine-test",
                service_names=("lex_clf_1", "lex_clf_2"),
            )
        )

    async def handle_command(self, line: str) -> None:
        if len(line) < 2:
            return

        cmd, *args = line.strip().split()

        match cmd:
            case "deploy":
                if len(args) != 2:
                    print("you need to provide exactly one filename and alias")
                    return

                # read file from args[0]
                d = ""
                with open(args[0]+".json") as f:
                    d = json.load(f)

                artifact = self.loader.load(d)
                print("artifact:")
                print(artifact)
                self.loader.register.deploy(artifact, args[1])
                print(f"{args[0], args[1]}")
            case "status":
                print(f"running={self.running}, pending tasks: {len(asyncio.all_tasks())}")
            case "list":
                self.loader.list_versions()
            case "exit" | "quit":
                print("Shutting down the engine")
                raise ShutdownRequested()
            case "":
                print("Hhi")
                pass
            case _:
                print(f"unkown command: {cmd!r} (try `help`)")

    async def run_cli(self) -> None:
        loop = asyncio.get_running_loop()
        print("Commands: deploy / status / list / exit")
        while self.running:
            line = await loop.run_in_executor(None, sys.stdin.readline)
            if not line:
                raise ShutdownRequested()
            await self.handle_command(line)

    async def run_event_source(self) -> None:
        loop = asyncio.get_running_loop()
        while self.running:
            if not self.loader.register.payload:
                await asyncio.sleep(0.1)
                continue

            def process_record() -> None:
                self.transport.process_one(
                    lambda record: scheduler(
                        record,
                        self.loader.register.payload[1],
                        self.transport,
                        self.domains,
                    )
                )

            await loop.run_in_executor(None, process_record)

    async def run(self) -> None:
        cli = asyncio.create_task(self.run_cli())
        events = asyncio.create_task(self.run_event_source())

        done, pending = await asyncio.wait(
            {cli, events},
            return_when=asyncio.FIRST_EXCEPTION,
        )

        for task in pending:
            task.cancel()
        for task in done:
            exc = task.exception()
            if exc and not isinstance(exc, asyncio.CancelledError):
                print(f"task ended with error: {exc}")

    # Signal handler
    def request_shutdown(self, *_) -> None:
        self.running = False
        print("\nSIG shutdown")


async def main() -> None:
    engine = Engine()
    try:
        await engine.run()
    finally:
        engine.running = False
        engine.transport.close()
        print("Engine is stopped")


if __name__ == "__main__":
    asyncio.run(main())
