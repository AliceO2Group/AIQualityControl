"""Helpers for construct_http_to_bookkeeping.py and tool_spec.py: the Node.js bridge to
Bookkeeping's own schemas and value normalisation."""

from __future__ import annotations

import datetime as _dt
import difflib
import json
import subprocess
from pathlib import Path
from typing import Any, Mapping

JS_DIR = Path(__file__).parent / "js"
BUILD_QUERY_JS = JS_DIR / "build_query.js"
RESOLVE_ENDPOINTS_JS = JS_DIR / "resolve_endpoints.js"


class BookkeepingQueryError(ValueError):
    """Raised when an intent cannot be turned into a valid Bookkeeping request."""


def suggest(name: str, options) -> str:
    close = difflib.get_close_matches(name, list(options), n=3, cutoff=0.5)
    return f" Did you mean: {', '.join(close)}?" if close else ""


def run_node(script: Path, payload: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """Run a script in js/ with an optional JSON payload on stdin and return its JSON output."""
    try:
        result = subprocess.run(
            ["node", str(script)],
            cwd=JS_DIR,
            input=json.dumps(payload) if payload is not None else "",
            capture_output=True,
            text=True,
            timeout=10,
        )
    except FileNotFoundError as exc:
        raise BookkeepingQueryError(
            f"node is not on PATH -- {script.name} needs Node.js (>=22) to run, see README.md.",
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise BookkeepingQueryError(f"{script} timed out") from exc
    if result.returncode != 0 or not result.stdout.strip():
        raise BookkeepingQueryError(
            f"{script} failed (exit {result.returncode}): {result.stderr.strip() or 'no output'}",
        )
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise BookkeepingQueryError(f"{script} produced non-JSON output: {result.stdout[:500]!r}") from exc


def describe_filters(schema_resource: str | None) -> dict[str, Any]:
    """Each filter field's live shape and allowed values, from Bookkeeping's real Joi schema."""
    if not schema_resource:
        return {}
    result = run_node(BUILD_QUERY_JS, {"mode": "describe", "resource": schema_resource})
    return result.get("filters", {}) if result.get("ok") else {}


def json_safe(value: Any) -> Any:
    """Recursively turn dates into ISO strings so `value` can be sent to Node as JSON."""
    if isinstance(value, (_dt.datetime, _dt.date)):
        if isinstance(value, _dt.datetime) and value.tzinfo is None:
            value = value.replace(tzinfo=_dt.timezone.utc)
        return value.isoformat()
    if isinstance(value, Mapping):
        return {k: json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(v) for v in value]
    return value


def as_date(value: Any, where: str) -> str:
    """Normalise a date to something Joi.date() accepts (ISO 8601 or ms epoch)."""
    if isinstance(value, _dt.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=_dt.timezone.utc)
        return value.isoformat()
    if isinstance(value, _dt.date):
        return value.isoformat()
    if isinstance(value, bool):
        raise BookkeepingQueryError(f"{where}: expected a date, got a boolean")
    if isinstance(value, (int, float)):
        # The API reads bare numbers as milliseconds since the epoch.
        if value < 10_000_000_000:
            raise BookkeepingQueryError(
                f"{where}: numeric dates are milliseconds since the epoch; {value} looks like seconds",
            )
        return str(int(value))
    if isinstance(value, str):
        return value
    raise BookkeepingQueryError(f"{where}: unsupported date type {type(value).__name__}")


def as_bool(value: Any, where: str) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str) and value.lower() in ("true", "false"):
        return value.lower()
    raise BookkeepingQueryError(f"{where}: expected a boolean, got {value!r}")

