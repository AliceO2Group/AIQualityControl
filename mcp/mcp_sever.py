"""
Bookkeeping MCP server
Exposes one tool: bookkeeping_runs_list, a read-only search of ALICE runs in Bookkeeping (GET /api/runs).

    python mcp_sever.py        # stdio, from mcp/ (test_mcp_tools.ipynb and agent/evals_phoenix start it for you)

Needs mcp/.venv/permissions/: tokens.py (BOOKKEEPING_PERSONAL_TOKEN) and ali-bookkeeping.cern.ch.pem.
Standard library + fastmcp/pydantic only: it does not need Node.js or bookkeeping-spec-generation/.
"""

import csv
import io
import json
import ssl
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastmcp import FastMCP
from fastmcp.tools import ToolResult

BASE_DIR = Path(__file__).resolve().parent  # mcp/
PERMISSIONS_DIR = BASE_DIR / ".venv" / "permissions"  # tokens.py + CA bundle; kept out of git by .venv/.gitignore

sys.path.insert(0, str(PERMISSIONS_DIR.parent))
from permissions.tokens import BOOKKEEPING_PERSONAL_TOKEN as TOKEN  # noqa: E402

sys.path.insert(0, str(BASE_DIR))
from tool_schemas.bookkeeping_runs import Limit, Offset, Order, RunsFilters, RunsSortBy  # noqa: E402

TIMEOUT = 30  # seconds
TOOL_DESCRIPTIONS = BASE_DIR / "tool_descriptions"
RUNS_SEARCH_DESCRIPTION = (TOOL_DESCRIPTIONS / "bookkeeping_runs_list.md").read_text(encoding="utf-8").strip()
RUNS_OUTPUT_SCHEMA = json.loads((BASE_DIR / "tool_schemas" / "bookkeeping_runs_list_output.json").read_text(encoding="utf-8"))

CA_BUNDLE = PERMISSIONS_DIR / "ali-bookkeeping.cern.ch.pem"
BOOKKEEPING_API = "https://ali-bookkeeping.cern.ch/api"


class BookkeepingQueryError(ValueError):
    """A request Bookkeeping could not answer (missing token, HTTP error). The message goes back to the model."""


# Text longer than this is replaced by "<omitted: N chars>" (e.g. /runs' 8.8k-char rawCtpTriggerConfiguration).
# Copied, with shape_response() below, from bookkeeping-spec-generation/tool_spec.py: importing that module
# runs Node.js scripts (its js/ folder) at startup, and the server needs only these few lines of it.
MAX_STRING = 200


def _trim(value: Any) -> Any:
    if isinstance(value, dict):
        trimmed = {k: _trim(v) for k, v in value.items()}
        return {k: v for k, v in trimmed.items() if v not in (None, "", [], {})}
    if isinstance(value, list):
        return [_trim(v) for v in value]
    if isinstance(value, str) and len(value) > MAX_STRING:
        return f"<omitted: {len(value)} chars>"
    return value


def shape_response(payload: Any) -> Any:
    """A Bookkeeping JSON response as the model should see it: empty values (null, "", [], {}) dropped and
    text longer than MAX_STRING replaced by "<omitted: N chars>". Top-level keys are kept even when empty,
    so an empty result still reads as {"data": [], ...}."""
    if not isinstance(payload, dict):
        return payload
    return {k: _trim(v) for k, v in payload.items()}

def construct_http_request(filters, sort_by, order, limit, offset):
    """The tool's arguments -> the Bookkeeping GET URL for /runs (without the token).

    {"definitions": ["PHYSICS"], "o2start": {"from": "2024-01-01T00:00:00Z"}}
    -> /runs?filter[definitions][]=PHYSICS&filter[o2start][from]=2024-01-01T00:00:00Z&sort[runNumber]=desc&...
    """
    def flatten(value, prefix):
        if isinstance(value, dict):  # nested object -> one more [key]
            return [pair for key, item in value.items() for pair in flatten(item, f"{prefix}[{key}]")]
        if isinstance(value, list):  # list -> the same key repeated with []
            return [pair for item in value for pair in flatten(item, f"{prefix}[]")]
        if isinstance(value, bool):  # Python writes True, Bookkeeping wants true
            return [(prefix, "true" if value else "false")]
        return [(prefix, str(value))]

    params = []
    if filters is not None:
        # RunsFilters object -> plain dict: "from" instead of from_, filters the LLM left out dropped
        params += flatten(filters.model_dump(by_alias=True, exclude_none=True), "filter")
    params += [(f"sort[{sort_by}]", order), ("page[limit]", str(limit)), ("page[offset]", str(offset))]

    query = urllib.parse.urlencode(params, safe="[]", quote_via=urllib.parse.quote)
    return f"{BOOKKEEPING_API}/runs?{query}"


# A number in this range is read as a time: ms since 1970 between the years 2000 and 2100.
# Smaller numbers (runNumber, nFlps, runDuration, ...) are left as they are. File sizes arrive as text, so they
# are not affected either; a large numeric field like bytesReadOut would be (1.5e12 bytes would show as 2017).
TIME_MS_MIN = datetime(2000, 1, 1, tzinfo=timezone.utc).timestamp() * 1000
TIME_MS_MAX = datetime(2100, 1, 1, tzinfo=timezone.utc).timestamp() * 1000


def runs_to_csv(payload, url):
    """Bookkeeping's /runs reply  
    Compact text for the LLM: two summary lines, then one CSV row per run.
    request_url: https://ali-bookkeeping.cern.ch/api/runs?...
    runNumber,definition,runType,...
    551890,PHYSICS,PHYSICS,...
    """
    def cell(run, column):  
        value = run.get(column)
        if value is None:
            return ""
        if isinstance(value, (int, float)) and not isinstance(value, bool) and TIME_MS_MIN <= value <= TIME_MS_MAX:
            # A time: Bookkeeping sends ms since 1970; write it as UTC ISO-8601, the format the filters use.
            # (bool is excluded because Python counts True/False as numbers.)
            return datetime.fromtimestamp(value / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        if column == "runType":  # {"id": 1, "name": "PHYSICS"} -> PHYSICS
            return value.get("name", "")
        if column == "tags":  # [{"text": "ITS", ...}, ...] -> ITS;TPC
            return ";".join(tag.get("text", "") for tag in value)
        if column == "eorReasons":  # [{"category": "DETECTORS", "title": "TPC", "description": ...}] -> DETECTORS - TPC: ...
            return ";".join(
                " - ".join(filter(None, [reason.get("category"), reason.get("title")]))
                + (f": {reason['description']}" if reason.get("description") else "")
                for reason in value
            )
        if isinstance(value, (dict, list)):  # any other list or object, e.g. lhcFill, detectorsQualities
            return json.dumps(value, separators=(",", ":"))
        return value

    runs = payload.get("data", [])
    total = payload.get("meta", {}).get("page", {}).get("totalCount")
    # Columns: every field that appears in at least one run, in the order Bookkeeping sends them.
    columns = list(dict.fromkeys(field for run in runs for field in run))

    text = io.StringIO()
    text.write(f"totalCount: {total} (runs matching the filters, on all pages; {len(runs)} shown below)\n")
    text.write(f"request_url: {url}\n")
    writer = csv.writer(text, lineterminator="\n")  # quotes a cell only when it contains a comma, quote or newline
    writer.writerow(columns)
    for run in runs:
        writer.writerow([cell(run, column) for column in columns])
    return text.getvalue()


mcp = FastMCP(
    name="bookkeeping-database-server",
    instructions="Read-only search of ALICE runs in Bookkeeping through `bookkeeping_runs_list`; "
                "its description and input schema hold the rules for using it.",
)

@mcp.tool(
    name="bookkeeping_runs_list",  # the name the model calls
    title="Search ALICE runs in Bookkeeping (read-only).",  # human-readable only
    description=RUNS_SEARCH_DESCRIPTION,
    output_schema=RUNS_OUTPUT_SCHEMA,
)
def bookkeeping_runs_list(
    filters: RunsFilters | None = None,
    sort_by: RunsSortBy = "runNumber",
    order: Order = "desc",
    limit: Limit = 20,
    offset: Offset = 0,
) -> ToolResult:

    # The URL without the token is what goes back to the model; the token is added only for the request.
    url = construct_http_request(filters, sort_by, order, limit, offset)
    if not TOKEN:
        raise BookkeepingQueryError("No API token: set BOOKKEEPING_PERSONAL_TOKEN in .venv/permissions/tokens.py")
    authed_url = f"{url}&token={urllib.parse.quote(TOKEN, safe='')}"

    ssl_context = ssl.create_default_context(cafile=str(CA_BUNDLE))
    ssl_context.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN  # trust the CERN intermediate CA on its own
    try:
        with urllib.request.urlopen(authed_url, timeout=TIMEOUT, context=ssl_context) as response:  # noqa: S310
            payload = json.loads(response.read())
    except urllib.error.HTTPError as exc:
        # Bookkeeping's 400 body names the bad filter, so pass it on for the model to fix its call.
        body = exc.read().decode("utf-8", "replace")[:2000]
        raise BookkeepingQueryError(f"Bookkeeping returned HTTP {exc.code} for {url}. Response: {body}") from None

    structured = shape_response(payload)  # drops empty fields, shortens long text (see MAX_STRING above)
    structured["request_url"] = url  # so the model (and you, in traces) can see what was actually asked

    return ToolResult(content=runs_to_csv(structured, url), structured_content=structured)

if __name__ == "__main__":
    mcp.run(transport="stdio")  


