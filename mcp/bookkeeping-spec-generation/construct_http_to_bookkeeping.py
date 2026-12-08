"""
Turn an intent (resource, filters, page, sort, ...) into a validated, token-free GET URL for the
ALICE Bookkeeping API. The MCP server (../mcp_sever.py) adds the token and fetches it.

Nothing about Bookkeeping is hand-typed here. ENDPOINTS is js/resolve_endpoints.js's output: every
real GET route, with its capabilities and description, discovered from the installed
@aliceo2/bookkeeping package. Filters are validated and encoded by Bookkeeping's own Joi schemas
(js/build_query.js), so a wrong name or shape is rejected locally, with the valid alternatives,
instead of as an HTTP 400. What the model is shown of ENDPOINTS lives in tool_spec.py.
"""

from __future__ import annotations

import os
import sys
import urllib.parse
from typing import Any, Mapping

try:
    from .utils import (
        BUILD_QUERY_JS, RESOLVE_ENDPOINTS_JS, BookkeepingQueryError,
        as_bool, as_date, describe_filters, json_safe, run_node, suggest,
    )
except ImportError:
    from utils import (
        BUILD_QUERY_JS, RESOLVE_ENDPOINTS_JS, BookkeepingQueryError,
        as_bool, as_date, describe_filters, json_safe, run_node, suggest,
    )

__all__ = [
    "BASE_URL",
    "ENDPOINTS",
    "BookkeepingQueryError",
    "construct_http_to_Bookkeeping",
]

BASE_URL = os.environ.get("BOOKKEEPING_BASE_URL", "https://ali-bookkeeping.cern.ch/api").rstrip("/")
MAX_PAGE_LIMIT = int(os.environ.get("BOOKKEEPING_PAGE_LIMIT", 5000))  # server's PAGE_ITEMS_LIMIT
SORT_DIRECTIONS = ("asc", "desc")


def _load_endpoints() -> dict[str, dict[str, Any]]:
    """Routes js/resolve_endpoints.js can't make sense of are skipped with a warning; two routes
    deriving the same resource name is a bug in its naming logic, so that fails the import."""
    result = run_node(RESOLVE_ENDPOINTS_JS)
    errors = result.get("errors") or []
    fatal = [e for e in errors if e.get("fatal")]
    if fatal:
        broken = "; ".join(f"{e['handler']}: {e['message']}" for e in fatal)
        raise BookkeepingQueryError(
            f"could not resolve ENDPOINTS -- {broken}. resourceKeyFromHandler() in "
            "js/resolve_endpoints.js produced the same name for two routes; run "
            "`node js/discover_routes.js` to see the real routes and fix the naming logic.",
        )
    skipped = [e for e in errors if not e.get("fatal")]
    if skipped:
        details = "; ".join(f"{e['handler']}: {e['message']}" for e in skipped)
        print(f"bookkeeping-spec-generation: skipped {len(skipped)} route(s) while resolving ENDPOINTS -- {details}",
              file=sys.stderr)
    return result["endpoints"]


ENDPOINTS: Mapping[str, dict[str, Any]] = _load_endpoints()
# Paths are unique, so a resource can be named by its path as well as its derived name.
_BY_PATH: Mapping[str, str] = {endpoint["path"]: name for name, endpoint in ENDPOINTS.items()}


def _resolve(resource: str) -> str:
    """ENDPOINTS key for `resource`, given as its path (leading slash optional) or its name."""
    if resource in ENDPOINTS:
        return resource
    path = resource if resource.startswith("/") else f"/{resource}"
    if path in _BY_PATH:
        return _BY_PATH[path]
    raise BookkeepingQueryError(
        f"Unknown resource {resource!r}; resources are identified by their path.{suggest(path, _BY_PATH)}",
    )


def _build_filter_pairs(schema_resource: str, filters: Mapping[str, Any]) -> list[tuple[str, str]]:
    """Validate `filters` with Bookkeeping's real schema; return flat (`filter[...]`, value) pairs."""
    result = run_node(BUILD_QUERY_JS, {"mode": "validate", "resource": schema_resource, "filters": json_safe(dict(filters))})
    if not result.get("ok"):
        known_keys: list[str] | None = None
        messages = []
        for err in result.get("errors", []):
            path, message = err.get("path", ""), err.get("message", "invalid")
            if err.get("validValues"):
                message += f" Valid values: {', '.join(map(str, err['validValues']))}."
            elif "is not allowed" in message and path and "." not in path:
                if known_keys is None:
                    known_keys = sorted(describe_filters(schema_resource))
                message += suggest(path, known_keys)
            messages.append(f"filter[{path}]: {message}" if path else message)
        raise BookkeepingQueryError("; ".join(messages) or "filter validation failed")
    return [(f"filter{key}", value) for key, value in result["pairs"]]


_SORT_WORDS = {"asc": "asc", "ascending": "asc", "desc": "desc", "descending": "desc", "1": "asc", "-1": "desc"}


def _normalize_sort(sort: Mapping[str, Any] | str | list[str]) -> dict[str, str]:
    """`sort` as {column: "asc"|"desc"}. Also accepts the other common spellings of the same
    intent -- "-runNumber", ["-runNumber", "id"], {"runNumber": -1} -- so a model's first guess
    at the format works instead of costing a round trip."""
    if isinstance(sort, str):
        sort = [key.strip() for key in sort.split(",") if key.strip()]
    if isinstance(sort, (list, tuple)):
        return {key.lstrip("+-"): "desc" if key.startswith("-") else "asc" for key in map(str, sort)}
    normalized = {}
    for key, direction in sort.items():
        word = _SORT_WORDS.get(str(direction).strip().lower())
        if word is None:
            raise BookkeepingQueryError(
                f"sort[{key}]: direction {direction!r} not understood; use \"asc\" or \"desc\", "
                'e.g. {"runNumber": "desc"}',
            )
        normalized[key] = word
    return normalized


def construct_http_to_Bookkeeping(  # noqa: N802 - name is part of the tool contract
    resource: str,
    path_params: Mapping[str, Any] | None = None,
    filters: Mapping[str, Any] | None = None,
    page: Mapping[str, Any] | None = None,
    sort: Mapping[str, Any] | str | list[str] | None = None,
    include: Mapping[str, Any] | None = None,
    query: Mapping[str, Any] | None = None,
    base_url: str | None = None,
) -> dict[str, Any]:
    """Build a validated GET URL for the ALICE Bookkeeping API.

    Args:
        resource: the endpoint's path (e.g. ``"/runs/{runNumber}/logs"``) or its ENDPOINTS name.
        path_params: values for the ``{...}`` placeholders of the path.
        filters: e.g. ``{"definitions": ["PHYSICS"], "o2start": {"from": "2026-09-01T00:00:00Z"}}``.
        page: ``{"limit": 100, "offset": 0}``.
        sort: ``{"runNumber": "desc"}`` (``"-runNumber"`` and ``["-runNumber"]`` work too).
        include: ``{"effectiveQcFlags": True}`` where supported.
        query: flat query parameters such as ``{"from": ..., "to": ...}``.
        base_url: override the API root.

    Returns ``{"method", "resource", "url", "path", "params", "about", "notes"}``; the URL
    carries no token. Raises BookkeepingQueryError, naming the valid alternatives, if the intent
    can't map to a request the API accepts.
    """
    endpoint = ENDPOINTS[_resolve(resource)]
    resource = endpoint["path"]
    notes: list[str] = []
    path_params = dict(path_params or {})

    expected = endpoint["pathParams"]
    missing = [name for name in expected if name not in path_params]
    if missing:
        raise BookkeepingQueryError(f"{resource}: missing path parameter(s) {', '.join(missing)}")
    unexpected = [name for name in path_params if name not in expected]
    if unexpected:
        raise BookkeepingQueryError(
            f"{resource}: unexpected path parameter(s) {', '.join(unexpected)}; "
            f"this path takes {list(expected) or 'none'}",
        )
    path = endpoint["path"]
    for name, value in path_params.items():
        path = path.replace(f"{{{name}}}", urllib.parse.quote(str(value), safe=""))

    pairs: list[tuple[str, str]] = []

    if filters:
        if endpoint["filters"] is None:
            raise BookkeepingQueryError(
                f"{resource} takes no filter[...] parameters. Filter on a collection endpoint "
                f"instead ({', '.join(e['path'] for e in ENDPOINTS.values() if e['filters'])}), or "
                "post-process the response.",
            )
        pairs.extend(_build_filter_pairs(endpoint["filters"], filters))

    if page:
        if not endpoint["page"]:
            raise BookkeepingQueryError(f"{resource} is not paginated; drop the page argument")
        for key, value in page.items():
            if key not in ("limit", "offset"):
                raise BookkeepingQueryError(f"page[{key}] is not valid; use limit and/or offset")
            number = int(value)
            if key == "limit" and not 1 <= number <= MAX_PAGE_LIMIT:
                raise BookkeepingQueryError(f"page[limit] must be between 1 and {MAX_PAGE_LIMIT}")
            if key == "offset" and number < 0:
                raise BookkeepingQueryError("page[offset] must be >= 0")
            pairs.append((f"page[{key}]", str(number)))

    if sort:
        if not endpoint["sort"]:
            raise BookkeepingQueryError(f"{resource} cannot be sorted via the API; sort the result client-side")
        sort = _normalize_sort(sort)
        if endpoint["sortSingle"] and len(sort) > 1:
            raise BookkeepingQueryError(f"{resource} accepts exactly one sort key; got {', '.join(sort)}")
        for key, direction in sort.items():
            if key not in endpoint["sort"]:
                raise BookkeepingQueryError(
                    f"sort[{key}] is not sortable for {resource}. Sortable: {', '.join(endpoint['sort'])}."
                    f"{suggest(key, endpoint['sort'])}",
                )
            pairs.append((f"sort[{key}]", direction))

    if include:
        for key, value in include.items():
            if key not in endpoint["include"]:
                raise BookkeepingQueryError(
                    f"include[{key}] is not supported by {resource}"
                    f"{'; supported: ' + ', '.join(endpoint['include']) if endpoint['include'] else ''}",
                )
            pairs.append((f"include[{key}]", as_bool(value, f"include[{key}]")))

    query = dict(query or {})
    for key, value in query.items():
        if key not in endpoint["query"]:
            raise BookkeepingQueryError(
                f"{resource} does not accept the query parameter {key!r}"
                f"{'; accepted: ' + ', '.join(endpoint['query']) if endpoint['query'] else ''}",
            )
        pairs.append((key, as_date(value, key) if key in ("from", "to") else str(value)))
    missing_query = [key for key in endpoint["requiredQuery"] if key not in query]
    if missing_query:
        raise BookkeepingQueryError(f"{resource} requires the query parameter(s) {', '.join(missing_query)}")

    if endpoint["page"] and not page:
        notes.append(
            "No page[limit] given: the server applies its default cap and the answer may be truncated. "
            "Read meta.page.totalCount and paginate with page[offset] if it exceeds the returned rows.",
        )

    query_string = urllib.parse.urlencode(pairs, safe="[]", quote_via=urllib.parse.quote)
    root = (base_url or BASE_URL).rstrip("/")
    url = f"{root}{path}" + (f"?{query_string}" if query_string else "")

    return {
        "method": "GET",
        "resource": resource,
        "url": url,
        "path": path,
        "params": [list(pair) for pair in pairs],
        "about": endpoint["about"],
        "notes": notes,
    }

