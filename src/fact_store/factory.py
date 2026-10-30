from typing import Optional

from adapter import FactStoreAdapter
from config import DEFAULT_CONFIG
from exceptions import FactStoreError
from metrics import MetricsCollector


def create_adapter(config: Optional[dict] = None, metrics: Optional[MetricsCollector] = None) -> FactStoreAdapter:
    if config is None:
        config = {}
    if not isinstance(config, dict):
        raise ValueError(f"config must be a dict, got {type(config).__name__}")

    backend = config.get("backend", DEFAULT_CONFIG["backend"])
    if not isinstance(backend, str):
        raise ValueError(f"config['backend'] must be a string, got {type(backend).__name__}")

    if backend == "memory":
        from memory_adapter import MemoryFactStoreAdapter
        return MemoryFactStoreAdapter(metrics=metrics)

    if backend == "dragonfly":
        raise FactStoreError("Backend 'dragonfly' is not available in this build ") 

    raise ValueError(f"Unknown fact store backend: {backend!r}")
