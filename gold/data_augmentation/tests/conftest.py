from __future__ import annotations

import os
import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
repo_root = str(REPO_ROOT)
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

existing_pythonpath = os.environ.get("PYTHONPATH")
paths = [] if not existing_pythonpath else existing_pythonpath.split(os.pathsep)
if repo_root not in paths:
    os.environ["PYTHONPATH"] = (
        repo_root
        if not existing_pythonpath
        else repo_root + os.pathsep + existing_pythonpath
    )
