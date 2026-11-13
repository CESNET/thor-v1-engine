from typing import Any

from .exceptions import FactNotFoundError, FactOverwriteError, InvalidPathError


def get_by_path(data: dict | list, path: str) -> Any:
    if not path:
        return data
    tokens = path.split(".")
    current = data
    for token in tokens:
        if isinstance(current, dict):
            if token not in current:
                raise FactNotFoundError(f"Path '{path}' not found: key '{token}' is missing.")
            current = current[token]
        elif isinstance(current, list):
            try:
                idx = int(token)
            except ValueError as exc:
                raise InvalidPathError(f"Path '{path}' is invalid: expected list index and got '{token}'.") from exc
            if idx < 0 or idx >= len(current):
                raise FactNotFoundError(f"Path '{path}' is invalid: index {idx} is out of range.")
            current = current[idx]
        else:
            raise InvalidPathError(f"Path '{path}' is invalid: can not go through primitives with key '{token}'.")
    return current


def set_by_path(data: dict | list, path: str, value: Any) -> None:
    if not path:
        raise InvalidPathError("Path can not be empty.")

    tokens = path.split(".")
    current = data

    for i, token in enumerate(tokens[:-1]):
        next_token = tokens[i + 1]
        is_next_index = next_token.isdigit()

        if isinstance(current, dict):
            if token not in current:
                current[token] = [] if is_next_index else {}
            current = current[token]
        elif isinstance(current, list):
            try:
                idx = int(token)
            except ValueError as exc:
                raise InvalidPathError(f"Path '{path}' is invalid: expected list index and got '{token}'.") from exc
            if idx < 0 or idx >= len(current):
                raise InvalidPathError(f"Path '{path}' is invalid: index {idx} is out of range.")

            current = current[idx]
        else:
            raise InvalidPathError(f"Path '{path}' is invalid.")

    last_token = tokens[-1]
    if isinstance(current, dict):
        if last_token in current:
            raise FactOverwriteError(f"Fact '{path}' already exists and can not be overwriten.")
        current[last_token] = value
    elif isinstance(current, list):
        try:
            idx = int(last_token)
        except ValueError as exc:
            raise InvalidPathError(f"Path '{path}' is invalid: expected list index and got '{last_token}'.") from exc
        if idx < 0 or idx >= len(current):
            raise InvalidPathError(f"Path '{path}' is invalid: index {idx} is out of range.")

        raise FactOverwriteError(f"Fact '{path}' already exists and can not be overwriten.")

    else:
        raise InvalidPathError(f"Path '{path}' is invalid: parent key '{last_token}' is primitive.")
