"""
sync_filter_values
==================

Snapshot the values some filters accept into filter_values.json, then regenerate tool_spec.yaml.

Some filters take any string as far as Bookkeeping's Joi schemas are concerned (beamModes,
pdpBeamTypes, detectors, runTypes), but only values stored in the database ever match, and a
wrong spelling silently returns nothing. Bookkeeping lists those values on its own endpoints;
this script fetches them, and generate_tool_spec() shows them next to the filter.

Run by hand (needs the API token and network), then commit filter_values.json:

    python bookkeeping-spec-generation/sync_filter_values.py      # from mcp/

The MCP server only reads the snapshot, so it starts without network calls and the catalog the
model sees changes only when this script is run again.
"""

from __future__ import annotations

import datetime as _dt
import json
import ssl
import sys
import urllib.parse
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]  # this folder (tool_spec, ...), mcp/ (mcp_sever)
from construct_http_to_bookkeeping import construct_http_to_Bookkeeping  # noqa: E402
from mcp_sever import CA_BUNDLE, TIMEOUT, TOKEN  # noqa: E402  (token and CA bundle from mcp/.venv/permissions/)
from tool_spec import FILTER_VALUES_JSON, generate_tool_spec  # noqa: E402


def fetch_bookkeeping_data(resource: str, page: dict | None = None) -> dict:
    """GET one Bookkeeping listing (e.g. "/runTypes") and return its JSON. The URL is built and checked by
    construct_http_to_Bookkeeping; the token is added only for the request, with the CERN CA bundle."""
    url = construct_http_to_Bookkeeping(resource, page=page)["url"]
    authed_url = f"{url}{'&' if '?' in url else '?'}token={urllib.parse.quote(TOKEN, safe='')}"
    ssl_context = ssl.create_default_context(cafile=str(CA_BUNDLE))
    ssl_context.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN  # trust the CERN intermediate CA on its own
    with urllib.request.urlopen(authed_url, timeout=TIMEOUT, context=ssl_context) as response:  # noqa: S310
        return json.loads(response.read())

# Filter (path, then dotted field) -> (listing resource, field holding the value, field holding
# its ID). With an ID field the filter takes IDs, so the snapshot keeps name -> ID.
SOURCES = {
    "/lhcFills": {
        "beamTypes": ("/lhcFills/beamTypes", "beam_type", None),
    },
    "/runs": {
        "beamTypes": ("/lhcFills/beamTypes", "beam_type", None),
        "beamModes": ("/runs/beamModes", "name", None),
        "pdpBeamTypes": ("/runs/pdpBeamTypes", "beam_type", None),
        "detectors.values": ("/detectors", "name", None),
        "runTypes": ("/runTypes", "name", "id"),
        "tags.values": ("/tags", "text", None),
    },
    "/logs": {
        "tags.values": ("/tags", "text", None),
    },
}


def _fetch_values(resource: str, value_key: str, id_key: str | None) -> list[str] | dict[str, int]:
    # No `page`: live Bookkeeping rejects it on /runTypes ("query.page" is not allowed, checked 2026-12-08) and
    # returns every row without it. The npm package in js/ (1.20.0) still allows it, so the URL builder does not catch this.
    rows = fetch_bookkeeping_data(resource)["data"]
    # Values are matched trimmed ("QC " finds the same as "QC"). A value with a comma can't be
    # filtered on at all -- the filter is comma-joined on the wire, so the tag "EoS, DCS, SYNTHETIC"
    # becomes three tags -- so listing it would only mislead.
    rows = [{**row, value_key: row[value_key].strip()} for row in rows
            if row.get(value_key) and "," not in row[value_key]]
    if id_key:
        return {row[value_key]: row[id_key] for row in sorted(rows, key=lambda r: r[value_key])}
    return sorted({row[value_key] for row in rows})


def sync() -> dict:
    snapshot = {"synced": _dt.date.today().isoformat()}
    fetched = {}  # one request per source, even when several filters share it (/tags)
    for path, fields in SOURCES.items():
        snapshot[path] = {}
        for field, source in fields.items():
            if source not in fetched:
                fetched[source] = _fetch_values(*source)
            snapshot[path][field] = fetched[source]
    FILTER_VALUES_JSON.write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")
    return snapshot

if __name__ == "__main__":
    snapshot = sync()
    counts = ", ".join(f"{path} {f}: {len(v)}" for path, fields in snapshot.items() if isinstance(fields, dict)
                       for f, v in fields.items())
    print(f"wrote {FILTER_VALUES_JSON} ({counts})")
    generate_tool_spec()
    print("regenerated tool_spec.yaml")
