"""Shared helpers for the test suite.

Tests run against the live Dragonfly on a dedicated test database (DB 1 by
default), flushed before every test, so they never touch data on DB 0.
"""
import os
from typing import Optional

import redis

from adapter import FactStoreAdapter
from exceptions import FactStoreError
from factory import create_adapter
from metrics import MetricsCollector

TEST_URL = os.environ.get("THOR_TEST_STORE_URL", "redis://localhost:6379/1")


def flush_test_store() -> None:
    """Empty the test database."""
    redis.Redis.from_url(TEST_URL).flushdb()


def create_test_adapter(metrics: Optional[MetricsCollector] = None) -> FactStoreAdapter:
    """Create the real adapter on the test DB, flushed clean for the test."""
    try:
        adapter = create_adapter({"url": TEST_URL}, metrics=metrics)
    except FactStoreError as exc:
        raise RuntimeError(
            f"The test suite needs a running Dragonfly at {TEST_URL}.\n"
            "Start one from src/fact_store:  docker compose up -d --wait"
        ) from exc
    flush_test_store()
    return adapter
