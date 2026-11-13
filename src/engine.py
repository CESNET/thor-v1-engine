"""The THOR V1 engine's runtime
Author: Alex Petras (Alex.Petras@cesnet.cz)
"""

import asyncio
import json
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from core import (
    DomainDoc,
    Enlisted,
    FlowPlan,
    ResultArrived,
    apply_action,
)
from helpers.mock_gate import evaluate_gate
from kafka_transport import (
    KafkaContractError,
    KafkaRecord,
    KafkaTransport,
    KafkaTransportConfig,
    Envelope,
)

KAFKA_SERVER = "localhost:9092"
DEPLOYMENT_DIR = Path("deployments")


class ShutdownRequested(Exception):
    pass


def utc_now() -> str:
    """ISO-8601 UTC"""
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


class DeploymentRegistry:
    """Deployed flow artifacts, each with the plan compiled from it."""

    def __init__(self, root: Path = DEPLOYMENT_DIR) -> None:
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)
        self._plans: dict[str, FlowPlan] = {}
        self._aliases: dict[str, str] = {}
        self.current_version: str | None = None

    def deploy(self, artifact: dict[str, Any], alias: str) -> FlowPlan:
        plan = FlowPlan.build(artifact)
        self._path(plan.version).write_text(json.dumps(artifact, indent=2, sort_keys=True))
        self._plans[plan.version] = plan
        self._aliases[plan.version] = alias
        self.current_version = plan.version
        return plan

    def current(self) -> FlowPlan | None:
        if self.current_version is None:
            return None
        return self._plans[self.current_version]

    def plan_for(self, version: str | None) -> FlowPlan:
        """The plan a domain is pinned to. Unknown means the artifact was never deployed here."""
        if version is None or version not in self._plans:
            raise LookupError(
                f"domain is pinned to flow version {version!r}, which is not deployed; "
                "the engine must hold every version with live domains"
            )
        return self._plans[version]

    def versions(self) -> list[str]:
        return [
            f"{version} ({self._aliases[version]})"
            + (" [current]" if version == self.current_version else "")
            for version in self._plans
        ]

    def _path(self, version: str) -> Path:
        return self.root / f"{version}.json"


class Engine:
    def __init__(self) -> None:
        self.running = True
        self.registry = DeploymentRegistry()
        # The placeholder store: domain name -> serialized document. See store_save.
        self.docs: dict[str, dict[str, Any]] = {}
        self.transport: KafkaTransport | None = None
        self._deployed = asyncio.Event()
        # The seams core.py needs from the outside world: a gate evaluator (a stub for
        # now), and somewhere to put the rules it had to enforce.
        self.evaluate_gate = evaluate_gate
        self.report = lambda reason: print(f"  ! {reason}")

    # -- the store placeholder ------------------------------------------------------------

    def store_load(self, domain: str) -> DomainDoc | None:
        """Return a private copy of a domain's document, or None if it has none."""
        stored = self.docs.get(domain)
        if stored is None:
            return None
        return DomainDoc.from_json(json.loads(json.dumps(stored)))

    def store_save(self, doc: DomainDoc) -> None:
        """Write the document and "acknowledge" it by returning."""
        self.docs[doc.domain] = json.loads(json.dumps(doc.to_json()))

    # -- one record -----------------------------------------------------------------------

    def handle_record(self, record: KafkaRecord) -> None:
        """Apply one Kafka record: load, decide, save, publish."""
        message = record.envelope.as_dict()
        domain = message["domain"]

        if message["type"] == "domain.enlist":
            if domain in self.docs:
                self.report(f"{domain}: already enlisted, ignoring the duplicate")
                return
            plan = self.registry.current()
            if plan is None:
                raise RuntimeError("an enlist arrived before any flow was deployed")
            doc = DomainDoc(domain)
            action = Enlisted(message)
        else:
            doc = self.store_load(domain)
            if doc is None:
                raise LookupError(
                    f"result for domain {domain!r}, which was never enlisted on this engine"
                )
            # Pinned, not current: a domain finishes on the flow it started on.
            plan = self.registry.plan_for(doc.flow_version)
            action = ResultArrived(message)

        outbox = apply_action(
            doc, plan, action, self.evaluate_gate, utc_now(), self.report
        )

        if doc.dirty:
            self.store_save(doc)
        for body in outbox:
            self.publish(body)

    def publish(self, body: dict[str, Any]) -> None:
        """Stamp this message with its own identity and send it."""
        if self.transport is None:
            raise RuntimeError("no transport: nothing can be published before a deploy")
        envelope = Envelope(id=str(uuid.uuid7()), **body)
        if envelope.type == "service.dispatch":
            self.transport.publish_dispatch(envelope)
            print(f"  -> dispatch {envelope.data['node_id']}")
        elif envelope.type == "domain.finish":
            self.transport.publish_finish(envelope)
            print(f"  -> finish {envelope.domain} {envelope.data['state']}")
            print(self.docs.get(envelope.domain))
        else:
            raise KafkaContractError(f"the engine does not produce {envelope.type!r}")

    # -- operator commands ----------------------------------------------------------------

    async def handle_command(self, line: str) -> None:
        if len(line) < 2:
            return

        cmd, *args = line.strip().split()

        match cmd:
            case "deploy":
                if len(args) != 2:
                    print("usage: deploy <artifact-file> <alias>")
                    return
                self.deploy(args[0], args[1])
            case "show":
                self.show(args[0] if args else "")
            case "status":
                pending = [domain for domain in self.docs if self.docs[domain]["state"] == "running"]
                print(f"running={self.running}, domains live={len(self.docs)}, unfinished={len(pending)}")
                if pending:
                    print("  unfinished: " + ", ".join(sorted(pending)))
            case "list":
                print("\n".join(self.registry.versions()) or "nothing deployed")
            case "exit" | "quit":
                print("Shutting down the engine")
                raise ShutdownRequested()
            case "help":
                print("deploy <file> <alias> | show <domain> | status | list | exit")
            case _:
                print(f"unknown command: {cmd!r} (try `help`)")

    def deploy(self, filename: str, alias: str) -> None:
        path = Path(filename)
        if path.suffix != ".json":
            path = path.with_suffix(".json")

        try:
            artifact = json.loads(path.read_text())
            plan = self.registry.deploy(artifact, alias)
        except Exception as error:
            print(f"refused {path}: {error}")
            return

        print(f"deployed {alias} as flow version {plan.version}")

        if self.transport is not None:
            self.transport.close()
        self.transport = self._open_transport(plan)
        self._deployed.set()

    def show(self, domain: str) -> None:
        """Print a domain's document -- the only window into the decisions without tests."""
        stored = self.docs.get(domain)
        if stored is None:
            print(f"no document for {domain!r}")
            return
        print(json.dumps(stored, indent=2, sort_keys=True))

    def _open_transport(self, plan: FlowPlan) -> KafkaTransport:
        return KafkaTransport(
            KafkaTransportConfig(
                bootstrap_servers=KAFKA_SERVER,
                group_id="thor-engine-test",
                service_names=plan.service_names,
            )
        )


    async def run_cli(self) -> None:
        loop = asyncio.get_running_loop()
        print("Commands: deploy / show / status / list / help / exit")
        while self.running:
            line = await loop.run_in_executor(None, sys.stdin.readline)
            if not line:
                raise ShutdownRequested()
            await self.handle_command(line)

    async def run_event_source(self) -> None:
        await self._deployed.wait()
        loop = asyncio.get_running_loop()
        while self.running:
            await loop.run_in_executor(None, self.transport.process_one, self.handle_record)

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
            error = task.exception()
            if error and not isinstance(error, asyncio.CancelledError):
                print(f"task ended with error: {error}")
                raise error

    def request_shutdown(self, *_) -> None:
        self.running = False
        print("\nSIG shutdown")


async def main() -> None:
    engine = Engine()
    try:
        await engine.run()
    finally:
        engine.running = False
        if engine.transport is not None:
            engine.transport.close()
        print("Engine is stopped")


if __name__ == "__main__":
    asyncio.run(main())
