"""The named refusal an artifact store operation ends with when it cannot do what was asked."""

from __future__ import annotations

__all__ = ["ArtifactStoreError", "require"]


class ArtifactStoreError(RuntimeError):
    """``name`` is stable; ``detail`` says what was refused and never holds a credential."""

    def __init__(self, name: str, detail: str = "") -> None:
        super().__init__(f"{name}: {detail}" if detail else name)
        self.name = name
        self.detail = detail


def require(condition: bool, name: str, detail: str = "") -> None:
    """Raise ``ArtifactStoreError(name, detail)`` unless ``condition`` holds."""
    if not condition:
        raise ArtifactStoreError(name, detail)
