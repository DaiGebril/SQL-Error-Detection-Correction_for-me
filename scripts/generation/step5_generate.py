import csv
import random
import sys

from sql_agent.generation.mutations import EXPECTED, generate, load_catalog
from sql_agent.sandbox.db import Sandbox


def main():
    per_type = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    limit = int(sys.argv[2]) if len(sys.argv) > 2 else None
    rng = random.Random(42)

    with open("valid_queries.csv", encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    if limit:
        rows = rows[:limit]

    sb = Sandbox()
    catalog = load_catalog(sb.conn)
    seen, out, stats = set(), [], {}
    for n, r in enumerate(rows, 1):
        for etype, bad_sql, detail in generate(r["pg_sql"], rng, per_type, catalog, r["schema"]):
            key = (r["schema"], bad_sql)
            if key in seen or bad_sql == r["pg_sql"]:
                continue
            seen.add(key)
            s = stats.setdefault(etype, {"generated": 0, "kept": 0,
                                         "not_an_error": 0, "other_error": 0})
            s["generated"] += 1
            res = sb.run(r["schema"], bad_sql)
            if res["ok"]:
                s["not_an_error"] += 1
                continue
            if res["sqlstate"] not in EXPECTED[etype]:
                s["other_error"] += 1
                continue
            s["kept"] += 1
            out.append([f"{etype}-{len(out) + 1}", r["id"], r["split"], r["database"],
                        r["schema"], r["question"], etype, res["sqlstate"],
                        res["message"], bad_sql, r["pg_sql"], detail])
        if n % 500 == 0:
            print(f"  {n}/{len(rows)} queries done, {len(out)} samples kept")
    sb.close()

    with open("error_dataset.csv", "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["sample_id", "source_id", "split", "database", "schema",
                    "question", "error_type", "sqlstate", "error_message",
                    "bad_sql", "fixed_sql", "mutation_detail"])
        w.writerows(out)

    print("\nSummary per error type")
    for etype, s in stats.items():
        print(f"  {etype}: generated={s['generated']} kept={s['kept']} "
              f"not_an_error={s['not_an_error']} other_error={s['other_error']}")
    print(f"Total kept: {len(out)}  ->  saved error_dataset.csv")


if __name__ == "__main__":
    main()