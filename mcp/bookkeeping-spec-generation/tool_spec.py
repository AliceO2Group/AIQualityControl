"""
tool_spec
=========

What the model is *shown* of the Bookkeeping API, built on top of construct_http_to_bookkeeping's
ENDPOINTS (the automatically discovered registry, which this module never modifies):

    * the per-area YAML survey (generate_tool_spec) and the areas themselves (AREAS),
    * one resource's full detail (describe_resource),
    * each fetched response, trimmed (shape_response),
    * the Anthropic-format tool definition (TOOL_SPEC).

The first section below is the only hand-typed knowledge about Bookkeeping in the package:
upstream facts that are discovered faithfully but are wrong at the source, and filter meanings
the schemas don't carry. Everything after it is derived from ENDPOINTS.
"""

from __future__ import annotations

import json
import re
from collections import Counter
from pathlib import Path
from typing import Any, Mapping

try:  # imported as part of a package (bookkeeping_api.tool_spec in the old layout; the hyphenated folder name can't be)
    from .construct_http_to_bookkeeping import ENDPOINTS, MAX_PAGE_LIMIT, SORT_DIRECTIONS, _resolve
    from .utils import BookkeepingQueryError, describe_filters, suggest
except ImportError:  # run or imported with this folder (bookkeeping-spec-generation/) on sys.path
    from construct_http_to_bookkeeping import ENDPOINTS, MAX_PAGE_LIMIT, SORT_DIRECTIONS, _resolve
    from utils import BookkeepingQueryError, describe_filters, suggest

__all__ = ["SPEC", "AREAS", "TOOL_SPEC", "FILTER_VALUES_JSON", "describe_resource", "generate_tool_spec",
           "shape_response"]

_TOOL_SPEC_YAML = Path(__file__).parent / "tool_spec.yaml"
# Values some filters accept, snapshotted from Bookkeeping's listing endpoints by
# sync_filter_values.py (needs the token and network, so never run implicitly).
FILTER_VALUES_JSON = Path(__file__).parent / "filter_values.json"


# --------------------------------------------------------------------------- #
# Hand-typed: corrections and hints on top of upstream, keyed by path
# --------------------------------------------------------------------------- #

# Replacement descriptions for paths whose handler JSDoc (the source of "about") is a copy-paste
# error -- list handlers documented as "Creation of a new environment", runTypes as "Get all
# runs.". The model picks a resource by its description, so a wrong one is worse than none.
_ABOUT_OVERRIDES = {
    "/attachments/{attachmentId}": "Get one attachment's raw file content",
    "/environments": "List environments",
    "/environments/{envId}": "Get one environment",
    "/lhcFills": "List LHC fills",
    "/lhcFills/{fillNumber}": "Get one LHC fill",
    "/lhcFills/{fillNumber}/runs": "List the runs of an LHC fill",
    "/lhcFills/{fillNumber}/runs/{runNumber}": "Get one run of an LHC fill",
    "/qcFlagTypes": "List all QC flag types",
    "/qcFlags/perSimulationPass": "List all QC flags for a given simulation pass",
    "/runTypes": "List run types",
    "/runTypes/{runTypeId}": "Get one run type",
    "/runs/{runNumber}/flps": "List the FLPs of a run",
}
# GET routes upstream binds to a handler that can never answer: TagsController.patchLog
# unconditionally returns 501 Not Implemented. Left out of everything the model is shown.
_DEAD_PATHS = {"/tags/{tagId}/log"}
# Filters whose name alone leads a model to the wrong one: Bookkeeping's Joi schemas carry no
# descriptions, so this meaning can't be discovered. Keyed by path, then filter name.
_FILTER_HINTS = {
    "/runs": {
        "definitions": "what 'PHYSICS runs' usually means",
        "runTypes": "send the IDs, not the names; for PHYSICS/COSMICS/... use definitions",
        "detectorsQcNotBadFraction": "keys are _<detectorId>, ids from /detectors",
    },
}
# Value formats the Joi schemas can't express: plain strings the server splits on commas, and
# units/formats checked only in a .custom() validator. Keyed by path, then dotted field path;
# replaces the generated shape of that field.
_COMMA_LIST = "comma list"
_FILTER_FORMATS = {
    "/runs": {
        "fillNumbers": _COMMA_LIST,
        "runNumbers": f"{_COMMA_LIST}, ranges ok",
        "environmentIds": _COMMA_LIST,
        "lhcPeriods": _COMMA_LIST,
        "detectors.values": _COMMA_LIST,
        "runDuration.limit": "int (ms)",
    },
    "/lhcFills": {
        "fillNumbers": f"{_COMMA_LIST}, ranges ok",
        "runDuration.limit": '"H:MM:SS"',
        "beamDuration.limit": '"H:MM:SS"',
    },
    "/logs": {"author": _COMMA_LIST},
    "/dataPasses": {"permittedNonPhysicsNames": _COMMA_LIST},
}


# --------------------------------------------------------------------------- #
# Derived: the model's view of ENDPOINTS
# --------------------------------------------------------------------------- #

def _build_spec(endpoints: Mapping[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """ENDPOINTS keyed by path (every path is unique), with the corrections above applied."""
    spec = {}
    for name, endpoint in endpoints.items():
        path = endpoint["path"]
        if path in _DEAD_PATHS:
            continue
        about = _ABOUT_OVERRIDES.get(path, endpoint["about"])
        spec[path] = {**endpoint, "name": name, "about": about}
    return dict(sorted(spec.items()))


SPEC: Mapping[str, dict[str, Any]] = _build_spec(ENDPOINTS)


def _spec_entry(resource: str) -> dict[str, Any]:
    """SPEC entry for `resource`, given as a path or a derived name, like everywhere else."""
    path = ENDPOINTS[_resolve(resource)]["path"]
    if path not in SPEC:
        raise BookkeepingQueryError(f"Unknown resource {resource!r}.{suggest(path, SPEC)}")
    return SPEC[path]


def _segments(path: str) -> list[str]:
    return path.strip("/").split("/")


def _is_param(segment: str) -> bool:
    return segment.startswith("{")


def _build_areas(paths: list[str]) -> dict[str, list[str]]:
    """Group resources into areas, derived from the paths alone (nothing hand-maintained).

    The areas are the top-level collections (runs, logs, lhcFills, ...). A resource belongs to
    every collection its path touches, not just its first one: as a later literal segment
    (/tags/{tagId}/runs -> tags *and* runs, /statistics/runs/weeklyDataSize -> statistics and
    runs), or through a path param that identifies one (/ctp-trigger-counters/{runNumber} -> runs,
    because {runNumber} follows `runs` in most paths). A param no collection clearly owns, like
    {id}, links nothing."""
    collections = {_segments(path)[0] for path in paths}

    votes: dict[str, Counter] = {}
    for path in paths:
        segments = _segments(path)
        for previous, segment in zip(segments, segments[1:]):
            if _is_param(segment) and not _is_param(previous):
                votes.setdefault(segment, Counter())[previous] += 1
    owner = {}
    for param, counts in votes.items():
        ranked = counts.most_common(2)
        if ranked[0][0] in collections and (len(ranked) == 1 or ranked[0][1] > ranked[1][1]):
            owner[param] = ranked[0][0]

    areas: dict[str, list[str]] = {}
    for path in sorted(paths):
        segments = _segments(path)
        member_of = {s for s in segments if s in collections} | {owner[s] for s in segments if s in owner}
        for area in member_of:
            areas.setdefault(area, []).append(path)
    return dict(sorted(areas.items()))


AREAS: Mapping[str, list[str]] = _build_areas(list(SPEC))


def describe_resource(resource: str | None = None, filters: list[str] | None = None) -> dict[str, Any]:
    """Introspection helper: what a resource accepts, or every resource's path and description.
    Filter info comes live from the real schema (see js/build_query.js's "describe" mode), not a
    hand-maintained copy -- call this rather than guessing when unsure.

    `filters` narrows the (possibly large -- /runs has 42) filter detail to just the named
    fields, so a question that needs two filters doesn't pay for the other forty."""
    if resource is None:
        return {path: endpoint["about"] for path, endpoint in SPEC.items()}
    endpoint = _spec_entry(resource)
    shapes = describe_filters(endpoint["filters"])
    if filters:
        if not shapes:
            raise BookkeepingQueryError(f"{endpoint['path']} takes no filters")
        unknown = [f for f in filters if f not in shapes]
        if unknown:
            raise BookkeepingQueryError(
                "; ".join(f"{endpoint['path']} has no filter {f!r}.{suggest(f, shapes)}" for f in unknown)
                + f" Its filters: {', '.join(sorted(shapes))}.",
            )
        shapes = {f: shapes[f] for f in filters}
    hints = _FILTER_HINTS.get(endpoint["path"], {})
    shapes = {f: {**shape, "hint": hints[f]} if f in hints else shape for f, shape in shapes.items()}
    return {
        "resource": endpoint["path"],
        "name": endpoint["name"],
        "about": endpoint["about"],
        "path_params": list(endpoint["pathParams"]),
        "filters": shapes,
        "sortable": list(endpoint["sort"]),
        "sort_max_keys": 1 if endpoint["sortSingle"] else None,
        "paginated": endpoint["page"],
        "query": list(endpoint["query"]),
        "query_required": list(endpoint["requiredQuery"]),
        "include": list(endpoint["include"]),
    }


# Text longer than this is replaced by "<omitted: N chars>" (e.g. /runs' 8.8k-char
# rawCtpTriggerConfiguration). Raise it to let more of long fields through.
_MAX_STRING = 200


def _trim(value: Any) -> Any:
    if isinstance(value, dict):
        trimmed = {k: _trim(v) for k, v in value.items()}
        return {k: v for k, v in trimmed.items() if v not in (None, "", [], {})}
    if isinstance(value, list):
        return [_trim(v) for v in value]
    if isinstance(value, str) and len(value) > _MAX_STRING:
        return f"<omitted: {len(value)} chars>"
    return value


def shape_response(payload: Any) -> Any:
    """A Bookkeeping JSON response as the model should see it: empty values (null, "", [], {})
    dropped and text longer than _MAX_STRING replaced by "<omitted: N chars>". Top-level keys
    are kept even when empty, so an empty result still reads as {"data": [], ...}."""
    if not isinstance(payload, dict):
        return payload
    return {k: _trim(v) for k, v in payload.items()}


_YAML_PLAIN = re.compile(r"[A-Za-z0-9/(][^#]*")


def _yaml_scalar(text: str) -> str:
    """`text` as a YAML scalar: plain where that parses back unchanged, else double-quoted
    (a JSON string is a valid YAML double-quoted scalar)."""
    if _YAML_PLAIN.fullmatch(text) and ": " not in text and not text.endswith(":"):
        return text
    return json.dumps(text)


def _yaml_list(items) -> str:
    return f"[{', '.join(items)}]"


_COMPARE_OPERATORS = ["<", "<=", "=", ">=", ">"]
# Explains each shape _filter_shape() writes, once, in the catalog header.
_SHAPE_LEGEND = [
    "# Filter value shapes:",
    "#   text, int, number, bool: one value",
    "#   list: JSON array, e.g. [\"a\", \"b\"];  [A, B]: list of only these values;  a|b: exactly one of these",
    "#   comma list: one string, e.g. \"9867,9868\" (\"ranges ok\": \"12,15-18\")",
    "#   time window: {\"from\": ISO-8601, \"to\": ISO-8601}, either side optional",
    "#   compare X: {\"operator\": \"<\"|\"<=\"|\"=\"|\">=\"|\">\", \"limit\": X}",
    "#   {key: shape, ...}: object with these keys",
]


def _pattern_key(regex: str) -> str:
    """A key regex as a readable placeholder: "/^_\\d+$/" -> "_<n>"."""
    return regex.strip("/").lstrip("^").rstrip("$").replace(r"\d+", "<n>")


def _load_filter_values() -> dict[str, dict[str, Any]]:
    """filter_values.json (see sync_filter_values.py), or nothing if it was never synced."""
    if not FILTER_VALUES_JSON.exists():
        return {}
    snapshot = json.loads(FILTER_VALUES_JSON.read_text(encoding="utf-8"))
    return {path: fields for path, fields in snapshot.items() if isinstance(fields, dict)}


def _examples(message: str) -> list[str]:
    """Quoted examples in a schema error message: 'must look like "pp", "OO", etc.' -> pp, OO."""
    return [f'"{example}"' for example in re.findall(r'"([^"{}]+)"', message)]


def _filter_shape(field: Mapping[str, Any], formats: Mapping[str, str], values: Mapping[str, Any],
                  name: str) -> str:
    """One-line shape of a filter value (see _SHAPE_LEGEND), from describe_filters()' output.
    For one path, `formats` (_FILTER_FORMATS) replaces the shape of `name` or any nested key, and
    `values` (filter_values.json) adds the values a top-level filter accepts (a nested key's go in
    the line's comment, see _value_notes, so the {...} stays valid YAML)."""
    shape = formats[name] if name in formats else _schema_shape(field, formats, values, name)
    if name not in values or "." in name:
        return shape
    known = values[name]
    if isinstance(known, dict):  # the filter takes IDs; each name's ID goes in the comment
        return 'list of IDs as strings, e.g. ["1"]'
    return _yaml_list(known) if shape.startswith("list") else f"{shape} of {_yaml_list(known)}"


def _value_notes(values: Mapping[str, Any], name: str) -> list[str]:
    """What doesn't fit in the shape itself, as comment text: each name's ID for an ID filter
    ("IDs: PHYSICS=1, ..."), and the accepted values of nested keys ("values from [TPC, ITS]")."""
    notes = []
    if isinstance(values.get(name), dict):
        notes.append(f"IDs: {', '.join(f'{label}={id_}' for label, id_ in values[name].items())}")
    prefix = f"{name}."
    notes += [f"{key.removeprefix(prefix)} from {_yaml_list(known)}"
              for key, known in values.items() if key.startswith(prefix)]
    return notes


def _schema_shape(field: Mapping[str, Any], formats: Mapping[str, str], values: Mapping[str, Any],
                  name: str) -> str:
    kind, keys = field["kind"], field.get("keys", {})
    if kind in ("array", "stringArray"):
        if "allowed" in field:
            return _yaml_list(field["allowed"])
        items = field.get("items", {})
        if items.get("kind") == "number":
            return "list of numbers"
        examples = _examples(items.get("pattern_message", ""))
        return f"list, e.g. {', '.join(examples)}" if examples else "list"
    if kind == "object":
        if set(keys) == {"from", "to"} and all(k["kind"] == "date" for k in keys.values()):
            return "time window"
        if set(keys) == {"operator", "limit"} and keys["operator"].get("allowed") == _COMPARE_OPERATORS:
            return f"compare {_filter_shape(keys['limit'], formats, values, f'{name}.limit')}"
        parts = [f"{key}: {_filter_shape(sub, formats, values, f'{name}.{key}')}" for key, sub in keys.items()]
        parts += [f"{_pattern_key(p['key'])}: {_filter_shape(p['value'], formats, values, name)}"
                  for p in field.get("patterns", [])]
        return f"{{{', '.join(parts)}}}"
    if "allowed" in field:
        return "|".join(field["allowed"])
    if kind == "number":
        return "int" if field.get("integer") else "number"
    if kind == "boolean":
        return "bool"
    if kind == "date":
        return "ISO-8601"
    if "pattern" in field:
        return f"text matching {field['pattern']}"
    return "text"


def generate_tool_spec(area: str | None = None, resources: list[str] | None = None) -> str:
    """Compact, live-generated YAML survey keyed by path: each resource's description and
    capabilities, and (for filterable resources) each filter's name and one-line value shape
    (_filter_shape, explained once by _SHAPE_LEGEND in the header). With `area`, only that
    area's resources (see _build_areas); with `resources`, only those paths; without either, all of
    them (and only then is tool_spec.yaml rewritten, so it stays the full reference).

    The shapes are generated from the same Joi schemas validation runs, so they can't drift from
    what is accepted; only _FILTER_FORMATS/_FILTER_HINTS are hand-typed. Filters whose values
    live in the database get them from filter_values.json (sync_filter_values.py). describe_resource()
    still gives the full structured detail for one resource. Regenerated fresh on every call --
    nothing here is cached.

    Returns the text (for a tool wrapper to hand straight back to the model); the full survey
    is also written to tool_spec.yaml, for humans/debugging."""
    if resources is not None:
        paths = list(resources)
        scope = f"{len(paths)} of {len(SPEC)} resources"
    elif area is None:
        paths = list(SPEC)
        scope = f"all {len(paths)} resources"
    elif area in AREAS:
        paths = AREAS[area]
        scope = f"area {area}: {len(paths)} of {len(SPEC)} resources"
    else:
        raise BookkeepingQueryError(
            f"Unknown area {area!r}.{suggest(area, AREAS)} Areas: {', '.join(AREAS)}.",
        )

    lines = [
        f"# Bookkeeping API -- {scope}.",
        "# Each key is a resource: pass it verbatim as `resource`, filling {placeholders} via path_params.",
        "# Omitted keys mean no: no `paginate` = not paginated, no `filters` = takes no filter[...].",
        "# `filters` maps each filter name to the shape of its value; a wrong name or shape is",
        "# rejected with the valid options.",
        *_SHAPE_LEGEND,
    ]
    filter_values = _load_filter_values()  # read fresh, so a sync shows up without a restart
    for path in paths:
        endpoint = SPEC[path]
        lines.append(f"{path}:")
        lines.append(f"  about: {_yaml_scalar(endpoint['about'])}")
        if endpoint["page"]:
            lines.append("  paginate: true")
        if endpoint["sort"]:
            lines.append(f"  sort: {_yaml_list(endpoint['sort'])}")
            if endpoint["sortSingle"]:
                lines.append("  sort_max_keys: 1")
        required = [q for q in endpoint["query"] if q in endpoint["requiredQuery"]]
        optional = [q for q in endpoint["query"] if q not in endpoint["requiredQuery"]]
        if required:
            lines.append(f"  query_required: {_yaml_list(required)}")
        if optional:
            lines.append(f"  query_optional: {_yaml_list(optional)}")
        # `include` (only effectiveQcFlags) is not shown: the API answers HTTP 500 to it and no question needs it.
        # if endpoint["include"]:
        #     lines.append(f"  include: {{{', '.join(f'{name}: bool' for name in endpoint['include'])}}}")
        if endpoint["filters"]:
            hints = _FILTER_HINTS.get(path, {})
            formats = _FILTER_FORMATS.get(path, {})
            values = filter_values.get(path, {})
            lines.append("  filters:")
            for name, field in sorted(describe_filters(endpoint["filters"]).items()):
                notes = ([hints[name]] if name in hints else []) + _value_notes(values, name)
                hint = f"  # {'; '.join(notes)}" if notes else ""
                lines.append(f"    {name}: {_filter_shape(field, formats, values, name)}{hint}")

    text = "\n".join(lines) + "\n"
    if area is None and resources is None:
        _TOOL_SPEC_YAML.write_text(text, encoding="utf-8")
    return text


# --------------------------------------------------------------------------- #
# Tool definition for an LLM (Anthropic tool-use format)
# --------------------------------------------------------------------------- #

TOOL_SPEC: dict[str, Any] = {
    "name": "construct_http_to_Bookkeeping",
    "description": (
        "Build a validated read-only URL for the ALICE Bookkeeping API (ali-bookkeeping.cern.ch) "
        "from a question about runs, logbook entries, LHC fills, tags, detectors, environments, "
        "data passes or statistics, and fetch it.\n"
        "\n"
        "This tool does not describe its own resources or filters -- call "
        "`generate_tool_spec(area)` for the resources of one area (areas: "
        f"{', '.join(AREAS)}), or `describe_resource(resource, filters=[...])` for exact filter "
        "shapes. Never invent a resource or filter name; both tools reflect Bookkeeping's real, "
        "current schema, not a fixed list that can go stale.\n"
        "\n"
        "Conditions from the question each become one entry of `filters` (an object, comma-joined "
        "lists as a JSON array, time windows as {\"from\", \"to\"}, numeric comparisons as "
        "{\"operator\", \"limit\"}); a wrong shape or name is rejected locally with the valid "
        "alternatives, before any request reaches the real API. Ask for the smallest useful page "
        "(`page.limit`) and use `sort` when the question says 'latest'/'longest'/'first', where the "
        "chosen resource supports it.\n"
        "\n"
        "The result is {method, url, params, notes}. The URL contains no access token; the caller "
        "appends it. Never fabricate a URL yourself and never claim data you have not fetched."
    ),
    "input_schema": {
        "type": "object",
        "properties": {
            "resource": {
                "type": "string",
                "enum": list(SPEC),
                "description": "The path of the endpoint that answers the question -- see "
                                "`generate_tool_spec(area)` for what each one is and accepts.",
            },
            "path_params": {
                "type": "object",
                "description": "Values for the path placeholders, e.g. {\"runNumber\": 550123} or "
                                "{\"logId\": 42, \"attachmentId\": 7}.",
                "additionalProperties": {"type": ["string", "integer"]},
            },
            "filters": {
                "type": "object",
                "description": (
                    "Conditions from the question, one key of `filters` per condition -- only some "
                    "resources take filters at all. Never invent a filter name: call "
                    "`describe_resource(resource, filters=[...])` first if unsure, for the "
                    "authoritative, live shapes and allowed values of those filters. This tool "
                    "validates locally against Bookkeeping's own real rules before ever building a "
                    "URL, so a wrong shape or name is rejected with the valid alternatives, not "
                    "silently sent."
                ),
                "additionalProperties": True,
            },
            "page": {
                "type": "object",
                "properties": {
                    "limit": {"type": "integer", "minimum": 1, "maximum": MAX_PAGE_LIMIT},
                    "offset": {"type": "integer", "minimum": 0},
                },
                "additionalProperties": False,
            },
            "sort": {
                "type": "object",
                "description": "Sortable columns and direction vary per resource -- see "
                                "`describe_resource(resource)[\"sortable\"]`. Direction asc or desc.",
                "additionalProperties": {"type": "string", "enum": list(SORT_DIRECTIONS)},
            },
            "include": {
                "type": "object",
                "description": "Extra data to embed, where supported -- see "
                                "`describe_resource(resource)[\"include\"]`.",
                "additionalProperties": {"type": "boolean"},
            },
            "query": {
                "type": "object",
                "description": "Flat, non-filter parameters some resources require or accept "
                                "(e.g. from/to, name) -- see `describe_resource(resource)[\"query\"]`.",
                "additionalProperties": True,
            },
        },
        "required": ["resource"],
        "additionalProperties": False,
    },
}


if __name__ == "__main__":  # regenerate tool_spec.yaml
    generate_tool_spec()
    print(f"wrote {_TOOL_SPEC_YAML} ({len(SPEC)} resources, {len(AREAS)} areas)")
