"""``python -m ...scripts.retrain_job`` entrypoint.

The package split means ``scripts/retrain_job.py`` no longer exists
as a file (Python cannot have both ``scripts/retrain_job.py`` and
``scripts/retrain_job/`` in the same directory), so any caller that ran it
via the file-path form (``python scripts/retrain_job.py ...``) has been
updated to the module form (``python -m scripts.retrain_job ...`` /
``python -m map_prediction_model.scripts.retrain_job ...``, matching the
caller's working directory). This mirrors the ``if __name__ == "__main__":
main()`` guard that used to sit at the bottom of the old single-file module.
"""
from __future__ import annotations

from . import main

if __name__ == "__main__":
    main()
