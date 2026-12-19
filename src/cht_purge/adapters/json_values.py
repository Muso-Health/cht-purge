"""Narrowing of decoded JSON to the shapes an adapter expects."""

from __future__ import annotations

from cht_purge.application.ports import UnexpectedResponseError


def as_object(value: object, what: str) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(k, str) for k in value):
        raise UnexpectedResponseError(f"{what}: expected a JSON object")
    return value


def as_list(value: object, what: str) -> list[object]:
    if not isinstance(value, list):
        raise UnexpectedResponseError(f"{what}: expected a JSON array")
    return value


def as_int(value: object, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise UnexpectedResponseError(f"{what}: expected an integer, got {value!r}")
    return value


def as_str(value: object, what: str) -> str:
    if not isinstance(value, str):
        raise UnexpectedResponseError(f"{what}: expected a string, got {value!r}")
    return value


def field(container: dict[str, object], key: str, what: str) -> object:
    if key not in container:
        raise UnexpectedResponseError(f"{what}: missing {key!r}")
    return container[key]


def optional_int(container: dict[str, object], key: str) -> int | None:
    value = container.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value
