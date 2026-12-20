"""Platform-independent absolute-path test for configured locations."""

from __future__ import annotations

from pathlib import PurePosixPath, PureWindowsPath


def is_absolute_path(value: str) -> bool:
    r"""True when ``value`` is absolute as a Windows path or as a POSIX path.

    Windows forms are ``C:\x``, ``C:/x`` and ``\\host\share``; the POSIX form starts with
    ``/``.  A configuration written on one platform is validated the same way on the other, so the
    check looks at both forms instead of the running platform's.
    """
    return PureWindowsPath(value).is_absolute() or PurePosixPath(value).is_absolute()
