import pandas as pd

CAP = 5000  # max samples per error type in the balanced file

df = pd.read_csv("error_dataset.csv")
total = len(df)

counts = df["error_type"].value_counts()
report = pd.DataFrame({"samples": counts})
report["percent"] = (counts / total * 100).round(1)
report["ratio_vs_largest"] = (counts.max() / counts).round(1)
report.index.name = "error_type"
report.to_csv("class_balance.csv")

print(f"Total samples: {total}")
print(f"Distinct valid source queries: {df['fixed_sql'].nunique()}")
print(f"Databases covered: {df['database'].nunique()}")
print("\nSamples per error type")
print(report.to_string())
print("\nTrain / test split per error type")
print(pd.crosstab(df["error_type"], df["split"]).to_string())
print("\nSQLSTATE per error type")
print(pd.crosstab(df["error_type"], df["sqlstate"]).to_string())

balanced = pd.concat(
    [g.sample(n=min(len(g), CAP), random_state=42) for _, g in df.groupby("error_type")]
)
balanced = balanced.sample(frac=1, random_state=42)
balanced.to_csv("error_dataset_balanced.csv", index=False)
print(f"\nBalanced file: {len(balanced)} samples (max {CAP} per type)")
print(balanced["error_type"].value_counts().to_string())
print("\nSaved class_balance.csv and error_dataset_balanced.csv")