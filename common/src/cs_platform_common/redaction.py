"""Display-only redaction for secret values and option mappings.

``Secret`` wraps a string so that every implicit way of turning it into text (``repr``, ``str``,
``format``, ``%`` and f-string interpolation, logging) yields ``REDACTED_TEXT``. The real value is
only available through the explicit ``Secret.reveal()`` call, which is what an adapter uses when it
hands the value to a client library.

``Secret`` is deliberately not a ``str`` subclass: a ``str`` subclass keeps working in every
``%s`` and f-string and would print the real characters. Because its ``repr`` is masked, a frame
that holds one in a local variable renders as ``***REDACTED***`` even in a traceback captured with
``capture_locals=True``.

What redaction does not cover (callers must not rely on it): ``json.dumps`` of a revealed value or
of an options mapping (values are unchanged), the ``.items()``/``.values()`` views of a
``RedactedOptions``, ``vars()``/``__reduce__`` introspection of a ``Secret``, and any frame of the
caller that holds the raw string before wrapping it. That includes a frame that holds the whole
process environment (``os.environ`` or a copy): ``repr`` of a mapping renders every value, so a
traceback captured with ``capture_locals=True`` shows every secret in it. A function that takes an
environment mapping therefore passes it on unchanged (``None`` meaning "the process environment",
resolved inside the callee) or wraps it in ``EnvironmentView`` at once; it never binds
``os.environ`` to a local of its own. A mapping the *caller* chose to build and hold stays outside
this module.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping
from typing import Any

__all__ = ["REDACTED_TEXT", "EnvironmentView", "RedactedOptions", "Secret"]

REDACTED_TEXT = "***REDACTED***"


class Secret:
    """A string whose text forms are always ``REDACTED_TEXT``."""

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        if not isinstance(value, str):
            # The type name is not sensitive; the value never appears.
            raise TypeError(f"Secret requires a str, got {type(value).__name__}")
        self._value = value

    def reveal(self) -> str:
        """Return the real value as a plain ``str``."""
        return self._value

    def __repr__(self) -> str:
        return REDACTED_TEXT

    def __str__(self) -> str:
        return REDACTED_TEXT

    def __format__(self, format_spec: str) -> str:
        return REDACTED_TEXT

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Secret):
            return self._value == other._value
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self._value)


class RedactedOptions(dict[str, Any]):
    """A ``dict`` whose ``repr``/``str`` mask the values of ``secret_keys``.

    Item access, iteration, ``**options`` unpacking and equality all see the real values, so
    client libraries keep working. ``copy()``, ``|`` and the reflected ``|`` keep the mask (the
    base ``dict`` returns a plain ``dict`` for those); ``|=`` mutates in place and keeps the type.
    """

    __slots__ = ("_secret_keys",)

    def __init__(
        self,
        items: Mapping[str, Any] | Iterable[tuple[str, Any]] = (),
        /,
        *,
        secret_keys: Iterable[str],
    ) -> None:
        super().__init__(items)
        self._secret_keys: frozenset[str] = frozenset(secret_keys)

    @property
    def secret_keys(self) -> frozenset[str]:
        return self._secret_keys

    def __repr__(self) -> str:
        masked = {
            key: (REDACTED_TEXT if key in self._secret_keys else value)
            for key, value in self.items()
        }
        return f"{type(self).__name__}({masked!r})"

    def copy(self) -> RedactedOptions:
        return RedactedOptions(self, secret_keys=self._secret_keys)

    def __or__(self, other: Any) -> RedactedOptions:  # type: ignore[override]
        result = super().__or__(other)
        if result is NotImplemented:
            return NotImplemented
        return RedactedOptions(result, secret_keys=self._secret_keys)

    def __ror__(self, other: Any) -> RedactedOptions:  # type: ignore[override]
        result = super().__ror__(other)
        if result is NotImplemented:
            return NotImplemented
        return RedactedOptions(result, secret_keys=self._secret_keys)

    def __reduce__(self) -> tuple[Any, ...]:
        return (_rebuild_options, (dict(self), tuple(self._secret_keys)))


def _rebuild_options(items: dict[str, Any], secret_keys: tuple[str, ...]) -> RedactedOptions:
    return RedactedOptions(items, secret_keys=secret_keys)


class EnvironmentView(Mapping[str, str]):
    """A read-only view of an environment mapping whose ``repr`` never renders its content.

    Wrap ``os.environ`` (or a test mapping) in this before binding it to a local or a parameter
    that can be on the stack when an exception is raised.
    """

    __slots__ = ("_mapping",)

    def __init__(self, mapping: Mapping[str, str]) -> None:
        self._mapping = mapping

    def __getitem__(self, name: str) -> str:
        return self._mapping[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self._mapping)

    def __len__(self) -> int:
        return len(self._mapping)

    def __repr__(self) -> str:
        return "<environment mapping: content not shown>"
