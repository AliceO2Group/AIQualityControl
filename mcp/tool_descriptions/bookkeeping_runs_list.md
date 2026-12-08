Search ALICE runs in Bookkeeping (read-only). Use for questions about runs: which match conditions, how many, the latest, or one run's details. 

How to call:
- Known runs: `filters.runNumbers` as one string, e.g. "551890,551900-551905".
- Conditions: one `filters` entry each. "PHYSICS runs" is `definitions: ["PHYSICS"]`, not `runTypes`. Comma-list filters (`fillNumbers`, `lhcPeriods`) take one string, not an array.
- Periods: `o2start: {"from", "to"}`, UTC ISO-8601; "in 2024" ends at 2025-01-01T00:00:00Z.
- "How many": `limit: 1`, answer with `totalCount`.
- "Latest": `sort: {"runNumber": "desc"}`.

Returns a `totalCount` line, the `request_url` line, then a CSV table with one row per run (times in UTC; `runDuration` in ms; several tags or end-of-run reasons in one cell are separated by `;`). If `totalCount` exceeds the rows shown, the list is incomplete: narrow the filters. On an error, fix what it names instead of repeating the call.
