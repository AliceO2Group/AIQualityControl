"""
Run the "bookkeeping-lookups" dataset as a Phoenix experiment: every question goes through the agent
(run_question from the agent_loop.py), and the code evaluators in code_evaluators/ground_truth_checks.py (path / filter / answer) score it.

    python evals_phoenix/datasets/simple-lookups/upload_dataset.py     # once, from agent/
    python evals_phoenix/run_experiment.py     # each time you change a prompt or tool description

Needs `phoenix serve` running. Results: Phoenix UI -> Datasets -> bookkeeping-lookups -> Experiments,
where runs can be compared side by side. Edit the settings below; DRY_RUN = 1 tries one example
without saving anything.
"""

import asyncio
import datetime as dt
import sys
from pathlib import Path

EVALS_DIR = Path(__file__).resolve().parent
AGENT_DIR = EVALS_DIR.parent     # mcp/agent/: for evals_phoenix.*
MCP_DIR = AGENT_DIR.parent       # mcp/: for mcp_sever
# mcp/.venv/: for permissions.tokens. (Not `import mcp.mcp_sever`: `mcp` is also the MCP SDK package that
# fastmcp imports, and the SDK wins, so mcp_sever is imported by its own name from MCP_DIR.)
sys.path[:0] = [str(AGENT_DIR), str(MCP_DIR), str(MCP_DIR / ".venv")]

from fastmcp import Client  # noqa: E402
from openai import OpenAI  # noqa: E402
from phoenix.client import AsyncClient  # noqa: E402
from phoenix.otel import register  # noqa: E402

import mcp_sever  # noqa: E402
from evals_phoenix.agent_loop import (  # noqa: E402
    LLM_BASE_URL, MAX_RESULT_CHARS, MODEL, build_system_prompt, load_openai_tools, run_question,
)
from evals_phoenix.code_evaluators.ground_truth_checks import REFERENCE_CHECKS  # noqa: E402
from permissions.tokens import CERN_AI_GATEAWAY_PERSONAL_TOKEN  # noqa: E402

DATASET_NAME = "bookkeeping-lookups"
REPETITIONS = 1     # runs per question -- the model varies
CONCURRENCY = 1     # questions in flight at once (keep low for the gateway)
DRY_RUN = False     # True / N: run 1 / N examples without saving the experiment
MAX_ROUNDS = 10
NOTE = ""           # what changed in this run, stored with the experiment

# Records every OpenAI call, and every MCP tool call, in OpenTelemetry traces. The Phoenix UI shows the traces for each run.
register(project_name="qc-evals", auto_instrument=True)


async def main():
    phoenix = AsyncClient()
    dataset = await phoenix.datasets.get_dataset(dataset=DATASET_NAME)
    llm = OpenAI(api_key=CERN_AI_GATEAWAY_PERSONAL_TOKEN, base_url=LLM_BASE_URL)

    async with Client(mcp_sever.mcp) as client:
        system_prompt = await build_system_prompt(client)
        tools = await load_openai_tools(client)

        async def task(input):
            trace = await run_question(input["question"], client, llm, tools, system_prompt,
                                    max_rounds=MAX_ROUNDS, max_result_chars=MAX_RESULT_CHARS)
            return trace.to_dict()

        await phoenix.experiments.run_experiment(
            dataset=dataset,
            task=task,
            evaluators=REFERENCE_CHECKS,
            experiment_name=f"{MODEL} {dt.datetime.now():%Y-%m-%d %H:%M}",
            experiment_metadata={"model": MODEL, "max_rounds": MAX_ROUNDS,
                                "max_result_chars": MAX_RESULT_CHARS, "note": NOTE},
            repetitions=REPETITIONS,
            concurrency=CONCURRENCY,
            dry_run=DRY_RUN,
            timeout=300,   # seconds per question; several LLM rounds can take a while
        )

if __name__ == "__main__":
    asyncio.run(main())
