"""
Write a failure report for a Phoenix experiment: one file per evaluator plus a summary, in
eval_results/<experiment id>/. Reads the stored experiment only; no agent, database or LLM calls.

    python evals_phoenix/report_experiment.py [experiment id]    # from agent/; default: the newest experiment

Each <evaluator>.md groups the failures by reason, and for every failing case shows what was expected,
what the agent did (its tool calls) and what it answered. summary.md has the counts.
"""

import sys
from collections import defaultdict
from pathlib import Path

EVALS_DIR = Path(__file__).resolve().parent

from phoenix.client import Client  # noqa: E402

DATASET_NAME = "bookkeeping-lookups"


def reason(name: str, explanation: str, output: dict | None) -> str:
    if output is None:
        return "task failed, no output"
    if explanation.startswith("no truth") or "returned no values" in explanation:
        return "no SQL truth (harness problem, not the agent)"
    if name == "answer":
        return "values missing from the answer"
    if "successful fetches: none" in explanation:
        return "no successful fetch"
    return "wrong endpoint or path params" if name == "path" else "wrong filter / query"


def case_section(example: dict, output: dict | None, name: str, explanation: str) -> str:
    lines = [f"#### {example['metadata']['id']}", f"- Question: {example['input']['question']}",
             f"- Expected: {example['output']['truth'] if name == 'answer' else example['output']['accept']}",
             f"- Evaluator: {explanation}"]
    if output:
        lines.append("- Agent calls:")
        lines += [f"  - `{c['args']}` ok={c['ok']}" + (f" error: {c['error']}" if c["error"] else "") for c in output["calls"]]
        lines.append(f"- Agent answer: {output['answer']!r}")
    return "\n".join(lines)


def main():
    phoenix = Client()
    dataset = phoenix.datasets.get_dataset(dataset=DATASET_NAME)
    if len(sys.argv) > 1:
        experiment_id = sys.argv[1]
    else:
        experiment_id = max(phoenix.experiments.list(dataset_id=dataset.id), key=lambda m: m["created_at"])["id"]
    experiment = phoenix.experiments.get_experiment(experiment_id=experiment_id)

    examples = {e["id"]: e for e in dataset.examples}
    runs = {r["id"]: r for r in experiment["task_runs"]}

    scores = defaultdict(list)    # evaluator -> [(run, score, explanation)]
    for ev in experiment["evaluation_runs"]:
        scores[ev.name].append((runs[ev.experiment_run_id], ev.result["score"], ev.result["explanation"]))

    out_dir = EVALS_DIR / "eval_results" / experiment_id
    out_dir.mkdir(parents=True, exist_ok=True)
    summary = [f"# Experiment {experiment_id}", "", "Suggested changes are written by hand below the tables; "
               "re-running this script overwrites them.", "", "| Evaluator | Passed | Failed | Pass rate |", "|---|---|---|---|"]
    reasons = []

    for name, rows in scores.items():
        failed = [(run, expl) for run, score, expl in rows if score == 0]
        summary.append(f"| {name} | {len(rows) - len(failed)} | {len(failed)} | {1 - len(failed) / len(rows):.0%} |")
        by_reason = defaultdict(list)
        for run, expl in failed:
            by_reason[reason(name, expl, run["output"])].append((run, expl))

        page = [f"# {name}: {len(failed)} of {len(rows)} failed", ""]
        for why, cases in by_reason.items():
            reasons.append(f"- **{name}**: {why}: {len(cases)}")
            page += [f"## {why} ({len(cases)})", ""]
            page += [case_section(examples[run["dataset_example_id"]], run["output"], name, expl) + "\n" for run, expl in cases]
        (out_dir / f"{name}.md").write_text("\n".join(page))

    summary += ["", "## Failure reasons", "", *reasons, "", "## Suggested changes", ""]
    (out_dir / "summary.md").write_text("\n".join(summary))
    print(f"Wrote {out_dir}")


if __name__ == "__main__":
    main()
