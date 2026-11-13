from typing import Any

DEFAULT_CONFIG: dict[str, Any] = {
    "backend": "dragonfly",
    "url": "redis://localhost:6379",
    "timeout": 5.0,
}
