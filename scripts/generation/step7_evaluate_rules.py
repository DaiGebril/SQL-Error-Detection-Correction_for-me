import pandas as pd

from sql_agent.rules.rule_engine import detect_error_type


def evaluate(data):
    rows = []
    for label in sorted(data["error_type"].unique()):
        tp = ((data["predicted"] == label) & (data["error_type"] == label)).sum()
        fp = ((data["predicted"] == label) & (data["error_type"] != label)).sum()
        fn = ((data["predicted"] != label) & (data["error_type"] == label)).sum()
        precision = tp / (tp + fp) if tp + fp else 0.0
        recall = tp / (tp + fn) if tp + fn else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        rows.append({"error_type": label, "support": int(tp + fn),
                     "precision": round(precision, 4), "recall": round(recall, 4),
                     "f1": round(f1, 4)})
    return pd.DataFrame(rows)


df = pd.read_csv("error_dataset.csv")
df["predicted"] = [detect_error_type(s, m)
                   for s, m in zip(df["sqlstate"], df["error_message"])]

for name, data in [("ALL DATA", df), ("TEST SPLIT ONLY", df[df["split"] == "test"])]:
    accuracy = (data["predicted"] == data["error_type"]).mean()
    print(f"\n=== {name}: {len(data)} samples, accuracy = {accuracy:.4f} ===")
    print(evaluate(data).to_string(index=False))

print("\nConfusion matrix (rows = real type, columns = predicted)")
print(pd.crosstab(df["error_type"], df["predicted"]).to_string())

report = evaluate(df)
report.to_csv("rule_engine_report.csv", index=False)
wrong = df[df["predicted"] != df["error_type"]]
wrong.head(200).to_csv("rule_engine_mistakes.csv", index=False)
print(f"\nMistakes: {len(wrong)}  (saved rule_engine_report.csv and rule_engine_mistakes.csv)")