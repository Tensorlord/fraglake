"""Generic low-level helpers shared across the ``retrain_job`` package.

Pure code motion: every function here was moved verbatim from
``scripts/retrain_job.py`` (no logic changes). These are the small,
dependency-free helpers that multiple concern modules (matrix/plan/reports/
gates/bundle) and the package orchestrator (``__init__.py``) all call.
"""
from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence


def _parse_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    normalized = str(value).strip().lower()
    return normalized in {"1", "true", "yes", "y", "on"}


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_iso(dt: datetime) -> str:
    return dt.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _canonical_json(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def resolve_path(path_text: str, *, anchor_dir: Path) -> Path:
    path = Path(path_text)
    if path.is_absolute():
        return path
    return (anchor_dir / path).resolve()


def _split_cli_tokens(value: Any) -> List[str]:
    if value is None:
        return []
    raw_items: Sequence[Any]
    if isinstance(value, (list, tuple, set)):
        raw_items = list(value)
    else:
        raw_items = [value]

    tokens: List[str] = []
    for raw in raw_items:
        for token in str(raw).split(","):
            normalized = token.strip()
            if normalized:
                tokens.append(normalized)
    return tokens


def _dedupe_preserve_order(values: Iterable[str]) -> List[str]:
    out: List[str] = []
    seen: set[str] = set()
    for value in values:
        normalized = str(value).strip()
        if not normalized or normalized in seen:
            continue
        out.append(normalized)
        seen.add(normalized)
    return out


def _slugify_identifier(value: str, *, max_length: int = 80) -> str:
    normalized = re.sub(r"[^a-z0-9]+", "-", str(value).strip().lower()).strip("-")
    if not normalized:
        normalized = "run"
    if len(normalized) <= max_length:
        return normalized
    digest = hashlib.sha1(normalized.encode("utf-8")).hexdigest()[:10]
    keep = max(1, max_length - len(digest) - 1)
    return f"{normalized[:keep].rstrip('-')}-{digest}"


def _to_float(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    if parsed != parsed:
        return None
    if parsed in (float("inf"), float("-inf")):
        return None
    return parsed


def _as_mapping(value: Any) -> Dict[str, Any]:
    return dict(value) if isinstance(value, Mapping) else {}


def _merge_env_json_object(env: Mapping[str, str], key: str, extra: Mapping[str, str]) -> str:
    merged: Dict[str, str] = {}
    raw = env.get(key)
    if raw:
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ValueError(f"{key} must be a JSON object when provided via training.env") from exc
        if not isinstance(parsed, Mapping):
            raise ValueError(f"{key} must be a JSON object when provided via training.env")
        merged.update({str(k): str(v) for k, v in parsed.items() if v is not None})
    merged.update({str(k): str(v) for k, v in extra.items() if v is not None})
    return json.dumps(merged, sort_keys=True, separators=(",", ":"))


def _write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(dict(payload), indent=2), encoding="utf-8")


def _load_json(path: Path) -> Dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))
