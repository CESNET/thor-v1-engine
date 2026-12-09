"""Check the real demo's HTTP, Kafka and Dragonfly path with synthetic names."""

from __future__ import annotations

import json
import time
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from demo import TOPICS, URL


def request(path: str, payload: dict[str, Any] | None = None, *, origin: str = URL) -> dict[str, Any]:
    req = Request(
        URL + path,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={"Origin": origin, "Content-Type": "application/json"},
    )
    with urlopen(req, timeout=5) as response:
        return json.load(response)


def expect_rejection(domain: str, origin: str, expected: int) -> None:
    try:
        request("/api/runs", {"domain": domain, "scenario": "success", "score": 0.95}, origin=origin)
    except HTTPError as exc:
        if exc.code == expected:
            return
        raise
    raise AssertionError(f"Expected HTTP {expected}")


def check_scenario(scenario: str, score: float, state: str, outcome: str, *, reason: str | None = None) -> str:
    payload = {"domain": "smoke.example", "scenario": scenario, "score": score}
    run_id = request("/api/runs", payload)["id"]
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        run = request(f"/api/runs/{run_id}")
        assert not run["error"], run
        if run["finished"]:
            break
        time.sleep(0.2)
    else:
        raise AssertionError(f"Demo did not complete {scenario}")
    assert [event["topic"] for event in run["events"]] == list(TOPICS), run
    assert {event["message"]["correlation_id"] for event in run["events"]} == {run_id}, run
    result = run["events"][2]["message"]["data"]
    finish = run["events"][3]["message"]["data"]
    assert finish["state"] == state and run["store"]["state"] == state, run
    assert result["outcome"] == outcome, result
    assert (result["error"] or {}).get("code") == reason, result
    assert run["store"].get("lex_score") == (score if outcome == "success" else None), run
    print(f"{scenario} ({score}) → {state}; outcome={outcome}; reason={reason or '—'}", flush=True)
    return run["domain"]


def main() -> None:
    assert request("/api/flow")["mock"], "Start the demo in mock mode before running this smoke test."
    # Use a reserved second-level name outside .example, never a real domain.
    expect_rejection("smoke.invalid", URL, 400)
    expect_rejection("smoke.example", "http://untrusted.invalid", 403)
    domains = {
        check_scenario("success", 0.95, "halted", "success"),
        check_scenario("success", 0.25, "exhausted", "success"),
        check_scenario("no-result", 0, "exhausted", "skip"),
        check_scenario("timeout", 0, "exhausted", "error", reason="timeout"),
    }
    assert len(domains) == 4, "Repeat runs must use fresh domain keys."


if __name__ == "__main__":
    main()
