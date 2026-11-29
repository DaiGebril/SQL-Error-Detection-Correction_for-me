"""Generate the synthetic dataset, run the agent on it, and save the results.

Run from the project root:  python scripts/run_eval.py
"""
import json
import os

from sql_agent.evaluation.synthetic import OUT_DIR, build_dataset, evaluate, summarize


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    rows = build_dataset()
    print(f"Generated {len(rows)} labelled queries\n")
    results = evaluate(rows)
    metrics = summarize(results)

    with open(os.path.join(OUT_DIR, "synthetic_errors.jsonl"), "w", encoding="utf-8") as f:
        for r in results:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    with open(os.path.join(OUT_DIR, "metrics.json"), "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2)
    print(f"\nSaved {OUT_DIR}/synthetic_errors.jsonl and {OUT_DIR}/metrics.json")


if __name__ == "__main__":
    main()
