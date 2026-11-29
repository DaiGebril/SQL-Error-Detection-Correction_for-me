import sys

import pandas as pd

from sql_agent.rules.verifier import Verifier

sample_size = int(sys.argv[1]) if len(sys.argv) > 1 else 2000

df = pd.read_csv("error_dataset.csv")
verifier = Verifier()

print(f"Checking {df[['schema', 'fixed_sql']].drop_duplicates().shape[0]} distinct fixes...")
df["fix_verified"] = [verifier.fix_works(s, q)
                      for s, q in zip(df["schema"], df["fixed_sql"])]
good = int(df["fix_verified"].sum())
print(f"Fixes that run successfully: {good}/{len(df)} samples ({good / len(df):.2%})")

sample = df.sample(n=min(sample_size, len(df)), random_state=42)
print(f"Re-running {len(sample)} bad queries to check the error repeats...")
repeats = [verifier.error_reproduces(r.schema, r.bad_sql, r.error_type)
           for r in sample.itertuples()]
print(f"Errors that repeat with the same type: {sum(repeats)}/{len(sample)} "
      f"({sum(repeats) / len(sample):.2%})")
verifier.close()

final = df[df["fix_verified"]]
final.to_csv("error_dataset_verified.csv", index=False)
print(f"\nSaved error_dataset_verified.csv with {len(final)} samples "
      f"({len(df) - len(final)} removed)")