"""Builds the Grafana dashboards that read the Gold tables in PostgreSQL. Owner: member 6.

    python scripts/build_dashboards.py                 # writes monitoring/grafana/dashboards/*.json
    python scripts/build_dashboards.py --check DSN     # also runs every panel query on PostgreSQL

Editing the JSON by hand works too; this script keeps the panels consistent and lets
--check prove that every query runs on the real star schema.
"""
import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "monitoring" / "grafana" / "dashboards"
DS = {"type": "grafana-postgresql-datasource", "uid": "gold-postgres"}
PCT = {"unit": "percentunit", "decimals": 1}

# Facts in the selected time range, joined to their category.
FACT_RANGE = ("fact_query_events f LEFT JOIN dim_error_category c USING (category_key) "
              "WHERE $__timeFilter(f.event_ts)")
MY_FACT = ("fact_query_events f JOIN dim_user u USING (user_key) "
           "LEFT JOIN dim_error_category c USING (category_key) "
           "WHERE u.user_hash = '$user' AND $__timeFilter(f.event_ts)")


def target(sql, fmt="table"):
    return {"refId": "A", "datasource": DS, "rawQuery": True, "editorMode": "code",
            "format": fmt, "rawSql": " ".join(sql.split())}


def stat(title, sql, x, y, unit=None, desc=""):
    defaults = {"color": {"mode": "thresholds"}}
    defaults.update(unit or {})
    return {"type": "stat", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": 4, "h": 4}, "targets": [target(sql)],
            "fieldConfig": {"defaults": defaults, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": "value", "graphMode": "none", "textMode": "auto"}}


def timeseries(title, sql, x, y, w=12, h=8, desc=""):
    return {"type": "timeseries", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql, "time_series")],
            "fieldConfig": {"defaults": {"custom": {"drawStyle": "line", "lineWidth": 2,
                                                    "fillOpacity": 10}}, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom"},
                        "tooltip": {"mode": "multi"}}}


def bars(title, sql, x, y, w=12, h=8, desc=""):
    return {"type": "barchart", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql)],
            "fieldConfig": {"defaults": {}, "overrides": []},
            "options": {"orientation": "horizontal", "showValue": "auto",
                        "legend": {"showLegend": False}, "xTickLabelRotation": 0}}


def table(title, sql, x, y, w=24, h=9, desc=""):
    return {"type": "table", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [target(sql)],
            "fieldConfig": {"defaults": {}, "overrides": []}, "options": {"showHeader": True}}


def dashboard(uid, title, panels, description, templating=None):
    for i, p in enumerate(panels, 1):
        p["id"] = i
    return {"uid": uid, "title": title, "description": description, "schemaVersion": 39,
            "version": 1, "editable": True, "tags": ["gold", "member-6"],
            "time": {"from": "now-7d", "to": "now"}, "refresh": "1m",
            "templating": {"list": templating or []}, "panels": panels}


def business():
    p = [
        stat("Total queries", f"SELECT COUNT(*) AS total FROM {FACT_RANGE}", 0, 0),
        stat("Error rate", f"SELECT AVG(f.has_error::int) AS error_rate FROM {FACT_RANGE}", 4, 0, PCT,
             "Share of queries that failed."),
        stat("Fixed by users", f"""SELECT AVG(f.fixed_in_session::int) FILTER (WHERE f.has_error) AS fix_rate
             FROM {FACT_RANGE}""", 8, 0, PCT,
             "Failed queries the user fixed later in the same session (error-to-fix mining)."),
        stat("Agent success", f"""SELECT (COUNT(*) FILTER (WHERE f.analysis_status = 'fixed_verified'))::float
             / NULLIF(COUNT(*) FILTER (WHERE f.analysis_status IS NOT NULL AND f.has_error), 0) AS success
             FROM {FACT_RANGE}""", 12, 0, PCT,
             "Failed queries analyzed by the agent with a verified correction."),
        stat("Approval rate", f"""SELECT (COUNT(*) FILTER (WHERE f.approved))::float
             / NULLIF(COUNT(*) FILTER (WHERE f.analysis_status IN ('fixed_verified','fixed_unverified')), 0)
             AS approval FROM {FACT_RANGE}""", 16, 0, PCT,
             "Proposed corrections that users approved (feedback quality)."),
        stat("Active users", f"SELECT COUNT(DISTINCT f.user_key) AS users FROM {FACT_RANGE}", 20, 0),
        timeseries("Queries and failures", f"""SELECT $__timeGroupAlias(f.event_ts, $__interval),
             COUNT(*) AS queries, COUNT(*) FILTER (WHERE f.has_error) AS failed
             FROM {FACT_RANGE} GROUP BY 1 ORDER BY 1""", 0, 4),
        timeseries("Error rate over time", f"""SELECT $__timeGroupAlias(f.event_ts, $__interval),
             AVG(f.has_error::int) AS error_rate FROM {FACT_RANGE} GROUP BY 1 ORDER BY 1""", 12, 4),
        bars("Most common errors", f"""SELECT COALESCE(c.category_label, 'Unknown') AS category,
             COUNT(*) AS failed FROM {FACT_RANGE} AND f.has_error GROUP BY 1 ORDER BY 2 DESC""", 0, 12),
        timeseries("Error trend by category", f"""SELECT $__timeGroupAlias(f.event_ts, $__interval),
             COALESCE(c.category_label, 'Unknown') AS metric, COUNT(*) AS failed
             FROM {FACT_RANGE} AND f.has_error GROUP BY 1, 2 ORDER BY 1""", 12, 12),
        table("Correction success by category", f"""SELECT COALESCE(c.category_label, 'Unknown') AS category,
             COUNT(*) AS failed, ROUND(AVG(f.fixed_in_session::int)::numeric, 3) AS user_fix_rate,
             ROUND(AVG(f.seconds_to_fix) FILTER (WHERE f.fixed_in_session), 1) AS avg_seconds_to_fix
             FROM {FACT_RANGE} AND f.has_error GROUP BY 1 ORDER BY 2 DESC""", 0, 20, 12, 9),
        table("Databases with the most failures", f"""SELECT f.database_name AS database,
             COUNT(*) AS queries, COUNT(*) FILTER (WHERE f.has_error) AS failed,
             ROUND(AVG(f.has_error::int)::numeric, 3) AS error_rate
             FROM {FACT_RANGE} GROUP BY 1 ORDER BY 3 DESC LIMIT 15""", 12, 20, 12, 9),
    ]
    return dashboard("business", "Business", p,
                     "Totals, error rate, most common errors, trends, correction success and feedback "
                     "quality, from the Gold star schema (PostgreSQL).")


def my_mistakes():
    user_var = {
        "name": "user", "label": "User", "type": "query", "datasource": DS,
        "query": "SELECT user_hash FROM gold_user_summary ORDER BY total_queries DESC",
        "definition": "SELECT user_hash FROM gold_user_summary ORDER BY total_queries DESC",
        "refresh": 2, "sort": 0, "multi": False, "includeAll": False,
        "current": {}, "options": [],
    }
    p = [
        stat("My queries", f"SELECT COUNT(*) AS total FROM {MY_FACT}", 0, 0),
        stat("My failed queries", f"SELECT COUNT(*) FILTER (WHERE f.has_error) AS failed FROM {MY_FACT}", 4, 0),
        stat("My error rate", f"SELECT AVG(f.has_error::int) AS error_rate FROM {MY_FACT}", 8, 0, PCT),
        stat("I fixed", f"""SELECT AVG(f.fixed_in_session::int) FILTER (WHERE f.has_error) AS fixed
             FROM {MY_FACT}""", 12, 0, PCT),
        stat("Avg time to fix", f"""SELECT AVG(f.seconds_to_fix) FILTER (WHERE f.fixed_in_session) AS seconds
             FROM {MY_FACT}""", 16, 0, {"unit": "s", "decimals": 0}),
        stat("Platform error rate", f"SELECT AVG(f.has_error::int) AS error_rate FROM {FACT_RANGE}", 20, 0, PCT,
             "All users, for comparison."),
        bars("My most common mistakes", f"""SELECT COALESCE(c.category_label, 'Unknown') AS category,
             COUNT(*) AS failed FROM {MY_FACT} AND f.has_error GROUP BY 1 ORDER BY 2 DESC""", 0, 4),
        timeseries("My error rate over time", f"""SELECT $__timeGroupAlias(f.event_ts, $__interval),
             AVG(f.has_error::int) AS my_error_rate FROM {MY_FACT} GROUP BY 1 ORDER BY 1""", 12, 4),
        table("My recent mistakes", f"""SELECT f.event_ts AS time, COALESCE(c.category_label, 'Unknown') AS category,
             f.database_name AS database, f.sql_masked AS query,
             CASE WHEN f.fixed_in_session THEN 'fixed' ELSE 'not fixed' END AS outcome,
             f.seconds_to_fix FROM {MY_FACT} AND f.has_error ORDER BY f.event_ts DESC LIMIT 50""", 0, 12),
    ]
    return dashboard("my-mistakes", "My mistakes", p,
                     "One user's errors: counts, most common mistakes, trend and recent failed queries "
                     "(values masked). Pick the user (hashed id) at the top.", [user_var])


def expand_macros(sql):
    """Replace Grafana macros with plain SQL so the query can be tested on PostgreSQL."""
    sql = re.sub(r"\$__timeFilter\(([^)]+)\)", r"\1 BETWEEN now() - interval '3650 days' AND now() + interval '1 day'", sql)
    sql = re.sub(r"\$__timeGroupAlias\(([^,]+),\s*\$__interval\)", r"date_trunc('hour', \1) AS time", sql)
    return sql


def check(dsn, dashboards):
    import psycopg2

    conn = psycopg2.connect(dsn)
    cur = conn.cursor()
    cur.execute("SELECT user_hash FROM gold_user_summary ORDER BY total_queries DESC LIMIT 1")
    row = cur.fetchone()
    user = row[0] if row else "nobody"
    failures = 0
    for d in dashboards:
        for p in d["panels"]:
            sql = expand_macros(p["targets"][0]["rawSql"]).replace("$user", user)
            try:
                cur.execute(sql)
                rows = cur.fetchall()
                print(f"  ok   {d['title']} / {p['title']}: {len(rows)} row(s), first = {rows[0] if rows else None}")
            except Exception as e:  # report every broken panel, not only the first
                conn.rollback()
                failures += 1
                print(f"  FAIL {d['title']} / {p['title']}: {e}".splitlines()[0])
    conn.close()
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", metavar="DSN", help="run every panel query on this PostgreSQL")
    args = parser.parse_args()
    dashboards = [business(), my_mistakes()]
    for d, name in zip(dashboards, ["business.json", "my_mistakes.json"]):
        (OUT / name).write_text(json.dumps(d, indent=2) + "\n", encoding="utf-8")
        print(f"wrote {OUT / name} ({len(d['panels'])} panels)")
    if args.check and check(args.check, dashboards):
        sys.exit(1)


if __name__ == "__main__":
    main()
