"""Small dependency-free Prometheus text exporter for the Kafka transport."""

from __future__ import annotations

import threading
from collections import defaultdict
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any


_LATENCY_BUCKETS = (0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0)
_MAX_SERIES_PER_METRIC = 1_000


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _labels_text(labels: tuple[tuple[str, str], ...]) -> str:
    if not labels:
        return ""
    return "{" + ",".join(f'{key}="{_escape_label(value)}"' for key, value in labels) + "}"


class TransportMetrics:
    """Thread-safe counters, gauges, and latency histograms."""

    def __init__(self, max_series_per_metric: int = _MAX_SERIES_PER_METRIC) -> None:
        if max_series_per_metric < 1:
            raise ValueError("max_series_per_metric must be positive")
        self._lock = threading.Lock()
        self._max_series_per_metric = max_series_per_metric
        self._known_series: dict[str, set[tuple[tuple[str, str], ...]]] = defaultdict(set)
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], float] = defaultdict(float)
        self._gauges: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
        self._histograms: dict[
            tuple[str, tuple[tuple[str, str], ...]], tuple[list[int], int, float]
        ] = {}

    def _key(self, name: str, labels: dict[str, Any]) -> tuple[str, tuple[tuple[str, str], ...]]:
        normalized = tuple(sorted((key, str(value)) for key, value in labels.items()))
        known = self._known_series[name]
        if normalized not in known and len(known) >= self._max_series_per_metric:
            normalized = tuple((key, "__overflow__") for key, _value in normalized)
        known.add(normalized)
        return name, normalized

    def inc(self, name: str, amount: float = 1.0, **labels: Any) -> None:
        with self._lock:
            self._counters[self._key(name, labels)] += amount

    def set_gauge(self, name: str, value: float, **labels: Any) -> None:
        with self._lock:
            self._gauges[self._key(name, labels)] = value

    def observe(self, name: str, value: float, **labels: Any) -> None:
        with self._lock:
            key = self._key(name, labels)
            buckets, count, total = self._histograms.get(
                key, ([0] * len(_LATENCY_BUCKETS), 0, 0.0)
            )
            for index, bound in enumerate(_LATENCY_BUCKETS):
                if value <= bound:
                    buckets[index] += 1
            self._histograms[key] = (buckets, count + 1, total + value)

    def render(self) -> bytes:
        with self._lock:
            counters = list(self._counters.items())
            gauges = list(self._gauges.items())
            histograms = list(self._histograms.items())

        lines: list[str] = []
        for (name, labels), value in sorted(counters):
            lines.append(f"{name}{_labels_text(labels)} {value:g}")
        for (name, labels), value in sorted(gauges):
            lines.append(f"{name}{_labels_text(labels)} {value:g}")
        for (name, labels), (buckets, count, total) in sorted(histograms):
            for bound, bucket_count in zip(_LATENCY_BUCKETS, buckets):
                bucket_labels = tuple(sorted((*labels, ("le", str(bound)))))
                lines.append(f"{name}_bucket{_labels_text(bucket_labels)} {bucket_count}")
            infinite_labels = tuple(sorted((*labels, ("le", "+Inf"))))
            lines.append(f"{name}_bucket{_labels_text(infinite_labels)} {count}")
            lines.append(f"{name}_sum{_labels_text(labels)} {total:g}")
            lines.append(f"{name}_count{_labels_text(labels)} {count}")
        return ("\n".join(lines) + "\n").encode("utf-8")


class MetricsEndpoint:
    """Optional HTTP endpoint that exposes :class:`TransportMetrics`."""

    def __init__(self, metrics: TransportMetrics, host: str, port: int) -> None:
        self._metrics = metrics

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802 - stdlib handler API
                if self.path != "/metrics":
                    self.send_error(404)
                    return
                payload = metrics.render()
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, _format: str, *_args: Any) -> None:
                return

        # Scrapes are infrequent; a single server thread bounds resource use
        # if a monitoring client retries aggressively.
        self._server = HTTPServer((host, port), Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)
