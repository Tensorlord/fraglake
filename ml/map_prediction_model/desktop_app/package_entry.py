"""PyInstaller entrypoint for the desktop app package."""

from __future__ import annotations

from desktop_app.main import main


if __name__ == "__main__":
    raise SystemExit(main())
