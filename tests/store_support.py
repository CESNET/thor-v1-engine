"""Shared helpers for the fact store tests.

Tests run against the live Dragonfly on a dedicated test database (DB 1 by
default), flushed before every test, so they never touch data on DB 0. They
are skipped when no Dragonfly is reachable.
"""

import os
import unittest

import redis

from thor_engine.store.dragonfly_adapter import DragonflyFactStoreAdapter
from thor_engine.store.exceptions import FactStoreError
from thor_engine.store.factory import create_adapter
from thor_engine.store.metrics import MetricsCollector

TEST_URL = os.environ.get("THOR_TEST_STORE_URL", "redis://localhost:6379/1")


def flush_test_store() -> None:
    """Empty the test database."""
    redis.Redis.from_url(TEST_URL).flushdb()


def create_test_adapter(metrics: MetricsCollector | None = None) -> DragonflyFactStoreAdapter:
    """Create the real adapter on the test DB, flushed clean for the test."""
    try:
        adapter = create_adapter({"url": TEST_URL}, metrics=metrics)
    except FactStoreError as exc:
        raise unittest.SkipTest(
            f"no Dragonfly at {TEST_URL}; start one with `docker compose up -d --wait dragonfly`"
        ) from exc
    assert isinstance(adapter, DragonflyFactStoreAdapter)
    flush_test_store()
    return adapter
