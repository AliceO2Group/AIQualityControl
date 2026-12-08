"""
Score an existing Phoenix experiment again with the current code evaluators, without running the
agent: the stored outputs and the dataset's reference outputs are reused. Use it after editing
code_evaluators/ground_truth_checks.py.

    python evals_phoenix/rescore_experiment.py                      # list the experiments, from agent/
    python evals_phoenix/rescore_experiment.py <experiment id>      # score it with REFERENCE_CHECKS

Needs `phoenix serve` running. The new scores are added to the experiment (Phoenix UI -> Datasets ->
bookkeeping-lookups -> Experiments); nothing calls the LLM gateway or the database.
"""

import sys
from pathlib import Path

EVALS_DIR = Path(__file__).resolve().parent
AGENT_DIR = EVALS_DIR.parent
sys.path[:0] = [str(AGENT_DIR), str(AGENT_DIR.parent)]

from phoenix.client import Client  # noqa: E402

from evals_phoenix.code_evaluators.ground_truth_checks import REFERENCE_CHECKS  # noqa: E402

DATASET_NAME = "bookkeeping-lookups"

def main():
    phoenix = Client()
    if len(sys.argv) < 2:
        dataset = phoenix.datasets.get_dataset(dataset=DATASET_NAME)
        for meta in phoenix.experiments.list(dataset_id=dataset.id):
            print(f"{meta['id']}  {meta.get('metadata', {}).get('model', '')}  {meta.get('created_at', '')}")
        sys.exit("\nPass an experiment id to score it.")

    experiment = phoenix.experiments.get_experiment(experiment_id=sys.argv[1])
    phoenix.experiments.evaluate_experiment(experiment=experiment, evaluators=REFERENCE_CHECKS)


if __name__ == "__main__":
    main()
