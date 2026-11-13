from typing import Any, Dict

DEFAULT_CONFIG: Dict[str, Any] = {
    "backend": "dragonfly",
    "url": "redis://localhost:6379",
    "timeout": 5.0,
}
