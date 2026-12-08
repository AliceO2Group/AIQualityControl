"""
Code evaluators that compare the agent's output with the dataset's reference output. No LLM, and no
dependency on run_evals.py.

    output    = the task's Trace as a dict: {"answer": str, "calls": [{"tool", "args", "ok", ...}], ...}
    reference = the dataset example's output: {"accept": [...], "truth": [...] | None, "sql_error": ...}

- `path`   -- a successful fetch used an accepted endpoint and path params
- `filter` -- one successful fetch matched an accepted pair completely (endpoint, path params, query)
- `answer` -- every SQL truth value appears in the agent's final answer

Each scores 1.0 (pass) or 0.0 (fail) with an explanation. Pass `REFERENCE_CHECKS` as `evaluators=`.
"""

import re
from phoenix.client.experiments import create_evaluator

FETCH_TOOL_NAME = "fetch_bookkeeping_data"

NO_OUTPUT = {"score": 0.0, "label": "fail", "explanation": "the task failed, so there is no output to grade"}


def result(passed: bool, explanation: str) -> dict:
    return {"score": float(passed), "label": "pass" if passed else "fail", "explanation": explanation}

# --------------------------------------------------------------------------- #
# Comparing values helper functions
# --------------------------------------------------------------------------- #

MONTHS: list[str] = "jan feb mar apr may jun jul aug sep oct nov dec".split()
MONTH = "(" + "|".join(MONTHS) + ")[a-z]*"
ISO_TIME = re.compile(r"(\d{4}-\d{2}-\d{2})[T ]\d{2}:\d{2}(?::\d{2})?(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?", re.I)
DAY_MONTH_YEAR = re.compile(rf"\b(\d{{1,2}})(?:st|nd|rd|th)? {MONTH}\.? (\d{{4}})\b", re.I)
MONTH_DAY_YEAR = re.compile(rf"\b{MONTH}\.? (\d{{1,2}})(?:st|nd|rd|th)?, (\d{{4}})\b", re.I)


def iso_dates(text: str) -> str:
    """Every date in `text` as YYYY-MM-DD, so "2024-07-01T00:00:00Z", "1 July 2024" and "July 1, 2024"
    all become "2024-07-01". Numeric day/month forms such as 01/07/2024 are ambiguous and left alone.
    A time of day is dropped, not converted: a +02:00 offset is not shifted to UTC."""
    text = ISO_TIME.sub(r"\1", text)
    text = DAY_MONTH_YEAR.sub(lambda m: f"{m[3]}-{MONTHS.index(m[2].lower()) + 1:02d}-{int(m[1]):02d}", text)
    return MONTH_DAY_YEAR.sub(lambda m: f"{m[3]}-{MONTHS.index(m[1].lower()) + 1:02d}-{int(m[2]):02d}", text)


def normalize(text: str) -> str:
    """Lower-case; dates become YYYY-MM-DD; typographic dashes and quotes become plain ones; any
    whitespace (the model writes narrow no-break spaces) becomes one space; digit groups written
    with separators ("572 715", "572,715") are joined."""
    text = iso_dates(re.sub(r"\s+", " ", str(text)))
    text = re.sub(r"[‐-―−]", "-", text)
    text = re.sub(r"[‘’‛′]", "'", text)
    text = re.sub(r"[“”‟″]", '"', text)
    return re.sub(r"(?<=\d)[ ,](?=\d{3}\b)", "", text).lower()


def items(value) -> set[str]:
    """A list or a comma-separated string as a set of trimmed, lower-case strings, so spacing, order
    and case don't matter: "9849, 9867" and [9867, "9849"] both become {"9849", "9867"}; "Good" -> {"good"}."""
    parts = value if isinstance(value, list) else str(value).split(",")
    return {str(p).strip().lower() for p in parts}


def contains(expected, actual) -> bool:
    """`actual` holds everything in `expected`: dict keys recursively (`{}` = the key is present),
    list or comma-separated items as a subset, scalars equal ignoring case."""
    if isinstance(expected, dict):
        return isinstance(actual, dict) and all(k in actual and contains(v, actual[k]) for k, v in expected.items())
    if isinstance(expected, list) or (isinstance(expected, str) and "," in expected):
        return actual is not None and items(expected) == items(actual)
    if isinstance(actual, list):
        return items(expected) <= items(actual)
    return iso_dates(str(expected)).strip().lower() == iso_dates(str(actual)).strip().lower()


# --------------------------------------------------------------------------- #
# Fetches
# --------------------------------------------------------------------------- #

def successful_fetches(output: dict) -> list[dict]:
    return [c.get("args") or {} for c in output.get("calls") or [] if c.get("tool") == FETCH_TOOL_NAME and c.get("ok")]


def endpoint_matches(pair: dict, args: dict) -> bool:
    return args.get("resource") == pair["endpoint"] and contains(pair.get("path_params") or {}, args.get("path_params") or {})


def query_matches(pair: dict, args: dict) -> bool:
    query_args = {k: v for k, v in args.items() if k not in ("resource", "path_params")}
    return contains(pair.get("query") or {}, query_args)


def describe(fetches: list[dict], accept: list[dict]) -> str:
    sent = [f"{a.get('resource')} {a.get('path_params') or ''} {a.get('filters') or a.get('query') or ''}".strip()
            for a in fetches]
    wanted = [{k: v for k, v in pair.items() if v} for pair in accept]
    return f"successful fetches: {sent or 'none'}; wanted one of {wanted}"


def truncation_note(output: dict, passed: bool) -> str:
    if not passed and any(c.get("truncated") for c in output.get("calls") or []):
        return " [harness:truncated -- a tool result was cut by MAX_RESULT_CHARS]"
    return ""


# --------------------------------------------------------------------------- #
# Evaluators
# --------------------------------------------------------------------------- #

@create_evaluator(name="path")
def path_check(output, expected):
    if output is None:
        return NO_OUTPUT
    fetches = successful_fetches(output)
    passed = any(endpoint_matches(pair, args) for args in fetches for pair in expected["accept"])
    return result(passed, describe(fetches, expected["accept"]) + truncation_note(output, passed))


@create_evaluator(name="filter")
def filter_check(output, expected):
    if output is None:
        return NO_OUTPUT
    fetches = successful_fetches(output)
    passed = any(endpoint_matches(pair, args) and query_matches(pair, args)
                for args in fetches for pair in expected["accept"])
    return result(passed, describe(fetches, expected["accept"]) + truncation_note(output, passed))


@create_evaluator(name="answer")
def answer_check(output, expected):
    if output is None:
        return NO_OUTPUT
    truth = expected.get("truth")
    if truth is None:
        return result(False, f"no truth: {expected.get('sql_error')}")
    if not truth:
        return result(False, "the SQL returned no values")
    answer = normalize(output.get("answer") or "")
    missing = [v for v in truth if normalize(v) not in answer]
    passed = not missing
    return result(passed, f"{len(truth) - len(missing)}/{len(truth)} SQL values in answer; missing {missing[:5]}"
                + truncation_note(output, passed))

REFERENCE_CHECKS = [path_check, filter_check, answer_check]
    