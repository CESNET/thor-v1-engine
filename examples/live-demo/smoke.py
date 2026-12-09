"""Check the real demo's HTTP, compiler, Kafka and Dragonfly path with synthetic names."""

from __future__ import annotations

import json
import time
from typing import Any
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

from demo import URL

OPENER = build_opener(ProxyHandler({}))


def request(path: str, payload: dict[str, Any] | None = None, *, origin: str = URL) -> dict[str, Any]:
    req = Request(
        URL + path,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={"Origin": origin, "Content-Type": "application/json"},
    )
    with OPENER.open(req, timeout=5) as response:
        return json.load(response)


def expect_rejection(path: str, payload: dict[str, Any], status: int, *, origin: str = URL) -> dict[str, Any]:
    try:
        request(path, payload, origin=origin)
    except HTTPError as exc:
        if exc.code == status:
            return json.load(exc)
        raise
    raise AssertionError(f"Expected HTTP {status} from {path}")


def run_flow(scenario: str, score: float, *, service: str = "demo_lexical", try_compile: str | None = None) -> dict:
    payload = {"domain": "smoke.example", "scenario": scenario, "score": score, "service": service}
    run_id = request("/api/runs", payload)["id"]
    if try_compile is not None:
        expect_rejection("/api/compile", {"source": try_compile}, 409)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        run = request(f"/api/runs/{run_id}")
        assert not run["error"], run
        if run["finished"]:
            break
        time.sleep(0.2)
    else:
        raise AssertionError(f"Demo did not complete {scenario}")
    events = run["events"]
    assert {event["message"]["correlation_id"] for event in events} == {run_id}, run
    assert len({event["key"] for event in events}) == len(events), run
    finished = [event["message"]["data"] for event in events if event["message"]["type"] == "domain.finish"]
    assert len(finished) == 1, run
    finish = finished[0]
    assert run["store"]["state"] == finish["state"], run
    assert run["store"]["flow_version"] == finish["flow_version"] == run["flowVersion"], run
    print(
        f"{service}: {scenario} ({score}) → {finish['state']}; {len(events)} Kafka records; "
        f"flow={finish['flow_version'][:10]}",
        flush=True,
    )
    return run


def service_event(run: dict, service: str, *, kind: str = "service.result") -> dict:
    return next(
        event["message"]["data"]
        for event in run["events"]
        if event["message"]["type"] == kind and event["message"]["data"]["service"] == service
    )


def dispatched(run: dict) -> set[str]:
    return {
        event["message"]["data"]["service"] for event in run["events"] if event["message"]["type"] == "service.dispatch"
    }


def main() -> None:
    config = request("/api/flow")
    assert config["mock"], "Start the demo in mock mode before running this smoke test."
    default_source = config["defaultSource"]
    original = request("/api/compile", {"source": default_source})
    services = {entry["name"]: entry for entry in original["catalog"]}
    expected_services = set(services)
    assert services["demo_dns"]["arguments"] == {"ipv6": "boolean"}
    assert services["demo_page"]["arguments"] == {"page_title": "string"}
    assert services["demo_page"]["requires"] == ["dn", "dns.addresses"]
    assert services["demo_context"]["requires"] == ["page.has_login_form", "registration.age_days"]
    assert services["demo_lexical"]["arguments"] == {}
    good = {"domain": "smoke.example", "scenario": "success", "score": 0.95}
    expect_rejection("/api/runs", {**good, "domain": "smoke.invalid"}, 400)
    expect_rejection("/api/runs", good, 403, origin="http://untrusted.invalid")
    error = expect_rejection("/api/compile", {"source": 'step "unknown" { run missing; }'}, 400)
    assert "missing" in error["error"], error
    bad_ipv6 = expect_rejection("/api/compile", {"source": default_source.replace("ipv6=#false", 'ipv6="true"')}, 400)
    assert "expected boolean" in bad_ipv6["error"], bad_ipv6
    bad_title = expect_rejection(
        "/api/compile",
        {"source": default_source.replace('page_title="Synthetic example page"', "page_title=#false")},
        400,
    )
    assert "expected string" in bad_title["error"], bad_title
    assert request("/api/flow") == original, "Invalid source changed the active deployment."

    early = run_flow("success", 0.95)
    assert early["store"]["state"] == "halted"
    assert early["store"]["verdict_gate"] == "gate:high-lexical-score"
    assert dispatched(early) == {"demo_lexical", "demo_dns", "demo_registration"}
    assert "page" not in early["store"]
    late = run_flow("success", 0.25)
    assert late["store"]["state"] == "exhausted"
    assert dispatched(late) == expected_services
    assert service_event(late, "demo_dns", kind="service.dispatch")["args"] == {"ipv6": False}
    assert service_event(late, "demo_page", kind="service.dispatch")["args"] == {"page_title": "Synthetic example page"}
    assert late["store"]["dns"]["addresses"] == ["192.0.2.10"]
    assert late["store"]["page"]["title"] == "Synthetic example page"
    assert late["store"]["page"]["has_login_form"] is False
    assert late["store"]["context_score"] == 0.35

    skipped = run_flow("no-result", 0, service="demo_dns")
    assert service_event(skipped, "demo_dns")["outcome"] == "skip"
    assert "dns" not in skipped["store"] and "demo_page" not in dispatched(skipped), skipped
    timed = run_flow("timeout", 0, try_compile=default_source)
    timeout = service_event(timed, "demo_lexical")
    assert timeout["outcome"] == "error" and timeout["error"]["code"] == "timeout", timed
    assert "lex_score" not in timed["store"] and "demo_page" in dispatched(timed), timed

    try:
        edited = (
            default_source.replace("gt=0.9", "gt=0.99")
            .replace("ipv6=#false", "ipv6=#true")
            .replace('page_title="Synthetic example page"', 'page_title="Review fixture"')
        )
        changed = request("/api/compile", {"source": edited})
        assert changed["flow"]["version"] != original["flow"]["version"]
        replay = run_flow("success", 0.95)
        assert replay["flowVersion"] == changed["flow"]["version"]
        assert dispatched(replay) == expected_services and replay["store"]["state"] == "exhausted"
        assert service_event(replay, "demo_dns", kind="service.dispatch")["args"] == {"ipv6": True}
        assert service_event(replay, "demo_page", kind="service.dispatch")["args"] == {"page_title": "Review fixture"}
        assert service_event(replay, "demo_dns")["facts"]["addresses"] == ["2001:db8::10"]
        assert service_event(replay, "demo_page")["facts"]["title"] == "Review fixture"
        assert replay["store"]["dns"]["addresses"] == ["2001:db8::10"]
        assert replay["store"]["page"]["title"] == "Review fixture"
        print("Both edited arguments propagated through dispatch, result and Dragonfly.", flush=True)
        # Compile a subset too: the engine isolated broker still has the full catalog,
        # but the run does not depend on services omitted by the edited flow.
        subset = request("/api/compile", {"source": 'step "only one" { run demo_dns; }'})
        assert subset["defaultService"] == "demo_dns"
        one = run_flow("success", 0, service="demo_dns")
        assert one["flowVersion"] == subset["flow"]["version"] and dispatched(one) == {"demo_dns"}
        assert service_event(one, "demo_dns", kind="service.dispatch")["args"] == {"ipv6": False}
    finally:
        request("/api/compile", {"source": default_source})
    assert len({run["domain"] for run in (early, late, skipped, timed, replay, one)}) == 6


if __name__ == "__main__":
    main()
