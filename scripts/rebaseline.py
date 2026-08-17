"""Rewrite expected_fail_pct in config/dq_rules.json from the latest pipeline run.

Run this after a deliberate change to the data or the transform, so that future
runs alert on drift from the new baseline rather than on the change itself.
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline import db

RULES = Path("config/dq_rules.json")


def main():
    con = db.connect()
    try:
        observed = dict(
            con.execute("""
                SELECT rule_id, fail_pct FROM meta.dq_results
                WHERE run_id = (SELECT run_id FROM meta.pipeline_runs
                                WHERE status='SUCCESS' ORDER BY started_at DESC LIMIT 1)
            """).fetchall()
        )
    finally:
        con.close()

    if not observed:
        print("no successful run found; run the pipeline first")
        return

    rules = json.loads(RULES.read_text())
    changed = 0
    for rule in rules["rules"]:
        new = observed.get(rule["rule_id"])
        if new is not None and abs(new - rule["expected_fail_pct"]) > 0.01:
            print(f"{rule['rule_id']:<30} {rule['expected_fail_pct']:>7.2f}% -> {new:>7.2f}%")
            rule["expected_fail_pct"] = round(new, 2)
            changed += 1

    RULES.write_text(json.dumps(rules, indent=2) + "\n")
    print(f"updated {changed} baselines in {RULES}")


if __name__ == "__main__":
    main()
