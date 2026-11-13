from typing import Optional

from .adapter import FactStoreAdapter
from .config import DEFAULT_CONFIG
from .metrics import MetricsCollector


def create_adapter(config: Optional[dict] = None, metrics: Optional[MetricsCollector] = None) -> FactStoreAdapter:
    if config is None:
        config = {}
    if not isinstance(config, dict):
        raise ValueError(f"config must be a dict, got {type(config).__name__}")

    backend = config.get("backend", DEFAULT_CONFIG["backend"])
    if not isinstance(backend, str):
        raise ValueError(f"config['backend'] must be a string, got {type(backend).__name__}")

    if backend == "dragonfly":
        from .dragonfly_adapter import DragonflyFactStoreAdapter
        url = config.get("url", DEFAULT_CONFIG["url"])
        if not isinstance(url, str):
            raise ValueError(f"config['url'] must be a string, got {type(url).__name__}")
        timeout = config.get("timeout", DEFAULT_CONFIG["timeout"])
        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or timeout <= 0:
            raise ValueError(f"config['timeout'] must be a positive number, got {timeout!r}")
        return DragonflyFactStoreAdapter(url=url, metrics=metrics, timeout=float(timeout))

    raise ValueError(f"Unknown fact store backend: {backend!r}")
