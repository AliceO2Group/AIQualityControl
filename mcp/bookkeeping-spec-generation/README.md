# bookkeeping-spec-generation

(Formerly `bookkeeping_api/`.) A Python toolkit that turns a natural-language question into a validated,
read-only HTTP request against the ALICE Bookkeeping REST API (`https://ali-bookkeeping.cern.ch/api`), and
generates the catalog (`tool_spec.yaml`) and filter values (`filter_values.json`) used to write the MCP tool.

The MCP server one directory up ([`../mcp_sever.py`](../mcp_sever.py)) does **not** import this folder: its one
tool, `bookkeeping_runs_list`, builds its `/runs` URL itself, so it runs without Node.js. This folder is for
offline work: regenerating the spec, syncing filter values, and building URLs for other resources in scripts.

## Why

Bookkeeping rejects any unknown query key with HTTP 400 — a plausible-sounding filter is a
failed request, not a loose one. This tool validates locally, against Bookkeeping's *real*
rules, before ever building a URL, so a wrong filter name/shape is rejected with the valid
alternatives instead of silently sent. Nothing about which routes exist, what they accept, or
how to describe them is hand-typed: `js/` discovers all of it live from the installed
`@aliceo2/bookkeeping` npm package every time the process starts — by `require()`ing DTOs and
reading Joi's own `.describe()` where safe, or reading router/controller source as an AST where
it isn't. See [`js/discover_capabilities.js`](js/discover_capabilities.js)'s header for the
mechanism in detail.

## Usage

```python
from construct_http_to_bookkeeping import construct_http_to_Bookkeeping
from tool_spec import describe_resource, generate_tool_spec

request = construct_http_to_Bookkeeping(
    "/runs",
    filters={"definitions": ["PHYSICS"], "o2start": {"from": "2026-09-01T00:00:00Z"}},
    sort={"runNumber": "desc"},
    page={"limit": 20},
)
print(request["url"])  # token-free, safe to show/log
```

To fetch a resource from a script, `fetch_bookkeeping_data` in `sync_filter_values.py` builds the
request as above, appends the token, and sends it with the CERN CA bundle (both from `../.venv/permissions/`,
through `mcp_sever`):

```python
from sync_filter_values import fetch_bookkeeping_data   # with this folder on sys.path
payload = fetch_bookkeeping_data("/runTypes")
```

A resource is identified by its path (`"/runs"`, `"/runs/{runNumber}/logs"`, leading slash
optional); the derived names in `ENDPOINTS` (`"runs"`, `"logs_by_run_number"`) are accepted too.

What the model is shown lives in `tool_spec.py`, separate from the automatic registry and HTTP
code in `construct_http_to_bookkeeping.py`:

- `generate_tool_spec(area=None)` — YAML survey keyed by path: description, capabilities and
  filter *names*. With `area` (e.g. `"runs"`), only that area's resources; the full survey is
  also written to `tool_spec.yaml`.
- `AREAS` — the areas, derived from the paths alone. A resource belongs to
  every collection its path touches (`/tags/{tagId}/runs` is in both `tags` and `runs`), and
  to the collection a path param identifies (`/ctp-trigger-counters/{runNumber}` is in `runs`).
- `describe_resource(resource, filters=None)` — live detail for one resource (filters w/ shapes,
  sort, pagination, query params); `filters=[...]` narrows it to just those filters. Call this
  before guessing a filter's shape.

## MCP tools (`../mcp_sever.py`)

The server now has one tool, `bookkeeping_runs_list` (inputs in `../tool_schemas/bookkeeping_runs.py`,
description in `../tool_descriptions/bookkeeping_runs_list.md`). It does not use this folder. The earlier tools
built on it (`list_bookkeeping_resources`, `describe_bookkeeping_resource`, `fetch_bookkeeping_data`) were removed.

## Corrections to upstream

The only hand-typed Bookkeeping knowledge in the package sits at the top of `tool_spec.py`, and
affects only what the model is shown -- `ENDPOINTS` itself is never edited:

- `_ABOUT_OVERRIDES` replaces descriptions that are wrong in Bookkeeping's own JSDoc (list
  handlers documented as "Creation of a new environment", runTypes as "Get all runs.", ...),
  keyed by path.
- `_DEAD_PATHS` hides `GET /tags/{tagId}/log`, which upstream binds to `TagsController.patchLog`
  -- an unconditional 501 Not Implemented.
- `_FILTER_HINTS` adds a meaning to filters whose name alone misleads (Bookkeeping's Joi schemas
  carry no descriptions): e.g. `/runs`' `runTypes` takes run-type IDs, while "PHYSICS runs" means
  `definitions`. Shown under `filter_hints:` in the listing and as `hint` in `describe`.

Every fetched response goes through `shape_response` (in `tool_spec.py`) before the model sees
it: empty values are dropped and text over 300 characters (`_MAX_STRING`) becomes
`<omitted: N chars>`.

## Files

| File | What it is |
| --- | --- |
| [`construct_http_to_bookkeeping.py`](construct_http_to_bookkeeping.py) | `ENDPOINTS` (as discovered) and `construct_http_to_Bookkeeping` -- builds the validated, token-free URL. Holds no Bookkeeping-specific data itself. |
| [`utils.py`](utils.py) | Helpers: `BookkeepingQueryError`, the Node.js bridge (`run_node`, `describe_filters`), value normalisation. |
| [`tool_spec.py`](tool_spec.py) | What the model is shown: the hand-typed corrections, then `AREAS`, `generate_tool_spec`, `describe_resource`, `TOOL_SPEC`. |
| [`js/discover_routes.js`](js/discover_routes.js) | Every real GET route (path, handler, controller file), by parsing — never executing — `lib/server/routers/*.router.js`. |
| [`js/discover_capabilities.js`](js/discover_capabilities.js) | Pagination/sort/filter-fields/query/`include` and each resource's description, from the real DTO/controller source. |
| [`js/resolve_endpoints.js`](js/resolve_endpoints.js) | Joins the two above into `ENDPOINTS`, deriving each resource's name from its handler. What Python calls once per process. |
| [`js/build_query.js`](js/build_query.js) | Validates/encodes filter values by running Bookkeeping's real Joi schemas. Invoked per filtered call. |
| [`js/dataPassesFilterDto.js`](js/dataPassesFilterDto.js) | Hand-transcribed field list for `data_passes`' filter (built inline upstream, never exported). |
| [`tool_spec.yaml`](tool_spec.yaml) | Generated output of `generate_tool_spec()` — regenerate with `python3 tool_spec.py`. |
| [`sync_filter_values.py`](sync_filter_values.py) | Fetches the values database-backed filters accept (`beamModes`, `pdpBeamTypes`, `detectors`, `runTypes`) from Bookkeeping's listing endpoints into `filter_values.json`, then regenerates `tool_spec.yaml`. Needs the token; run by hand. |
| [`filter_values.json`](filter_values.json) | The snapshot `generate_tool_spec()` reads to show those values. Commit it; the server never fetches them itself. |

## What it covers

- Every real, well-formed GET route (currently 70) — the live list is `ENDPOINTS` or
  `generate_tool_spec()`. A route that's genuinely broken upstream (e.g.
  `TagsController.patchRun`, bound in the router but absent from its own controller's exports)
  is skipped, not exposed as a dead resource.
- Only `runs`, `logs`, `lhc_fills`, `data_passes` have *live-validated* filters (wired into
  `js/build_query.js`'s `SCHEMAS`). Other resources may show filter fields via
  `describe_resource()` without accepting them as input yet — see below.
- Write endpoints are out of scope: `discover_routes.js` only collects `method: 'get'`.

## Keeping it up to date

- **Filters**: `cd js && npm install @aliceo2/bookkeeping@latest`, then re-run
  `python3 tool_spec.py` (regenerates `tool_spec.yaml`). No rule to re-port — `schema.describe()` picks up
  any change automatically. Exception: if the *field list* inside `dataPasses.controller.js`'s
  inline filter changes, update `js/dataPassesFilterDto.js` to match (field names only, not
  validation rules).
- **Filter values** (beam modes, PDP beam types, detectors, run types): `python
  bookkeeping-spec-generation/sync_filter_values.py` from `mcp/`, then commit `filter_values.json`. Re-run when new
  values appear in Bookkeeping.
- **Paths/capabilities/descriptions**: nothing to do — they resolve live on next restart. A
  route that stops resolving is reported (non-fatal) in stderr, not a crash; only a
  resource-name collision between two real routes fails import (a bug in
  `resourceKeyFromHandler()`, not a messy upstream route).
- **Adding live filter validation for a new resource**: add its schema to `js/build_query.js`'s
  `SCHEMAS`, then one line to `FILTER_SCHEMA_BY_HANDLER` in `js/resolve_endpoints.js`.

## Prerequisites

- **Node.js ≥22** on `PATH` wherever this module is *imported* (not just called) —
  `js/discover_routes.js`, `discover_capabilities.js`, `resolve_endpoints.js`, `build_query.js`
  all run as subprocesses. Missing Node raises `BookkeepingQueryError` at import, not on first
  query.
- **The CERN CA bundle** at `../.venv/permissions/ali-bookkeeping.cern.ch.pem` and the token in
  `../.venv/permissions/tokens.py`. `fetch_bookkeeping_data` in `sync_filter_values.py` always verifies
  `ali-bookkeeping.cern.ch` against that bundle (the CERN intermediate CA is trusted on its own).
  Both are server-side constants -- never a parameter an LLM can see or supply on any MCP tool.

| Env var | Purpose | Default |
| --- | --- | --- |
| `BOOKKEEPING_BASE_URL` | API root. | `https://ali-bookkeeping.cern.ch/api` |
| `BOOKKEEPING_PAGE_LIMIT` | Client-side cap on `page[limit]`. | `5000` |

`../../permissions/tokens.py` is untracked and holds real tokens in plaintext — treat it like
any other secret.
