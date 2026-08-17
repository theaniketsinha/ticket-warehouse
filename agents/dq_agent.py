import json
import logging
from pathlib import Path
from typing import Any, Dict

from agents import prompts
from agents.profiler import compact, profile_table

log = logging.getLogger("agents.dq")

ARTIFACT = Path("config/dq_rules.json")

SCHEMA = {
    "type": "object",
    "properties": {
        "rules": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "rule_id": {"type": "string"},
                    "column": {"type": "string"},
                    "dimension": {
                        "type": "string",
                        "enum": ["completeness", "validity", "consistency", "uniqueness", "timeliness", "accuracy"],
                    },
                    "severity": {"type": "string", "enum": ["error", "warn"]},
                    "description": {"type": "string"},
                    "why": {"type": "string"},
                    "sql": {"type": "string"},
                    "expected_fail_pct": {"type": "number"},
                },
                "required": [
                    "rule_id", "column", "dimension", "severity",
                    "description", "why", "sql", "expected_fail_pct",
                ],
                "additionalProperties": False,
            },
        }
    },
    "required": ["rules"],
    "additionalProperties": False,
}


def propose_rules(con, llm, table: str = "bronze.tickets_raw") -> Dict[str, Any]:
    prof = profile_table(con, table)
    silver_cols = json.loads(Path("config/silver_schema.json").read_text())["columns"]
    result = llm.json(
        prompts.DQ_AGENT_SYSTEM,
        f"Bronze profile:\n{compact(prof)}\n\n"
        f"Silver columns available to your SQL:\n"
        + json.dumps([{"name": c["silver_column"], "type": c["type"]} for c in silver_cols], indent=1),
        SCHEMA,
    )
    ARTIFACT.parent.mkdir(parents=True, exist_ok=True)
    ARTIFACT.write_text(json.dumps(result, indent=2))
    log.info("proposed %s DQ rules -> %s", len(result["rules"]), ARTIFACT)
    return result


def validate_rules(con, rules: Dict[str, Any]) -> Dict[str, Any]:
    kept = []
    for rule in rules["rules"]:
        try:
            con.execute(f"SELECT count(*) FROM silver.tickets WHERE NOT ({rule['sql']})").fetchone()
            kept.append(rule)
        except Exception as exc:
            log.warning("rejected rule %s (unrunnable SQL): %s", rule["rule_id"], str(exc)[:120])
    dropped = len(rules["rules"]) - len(kept)
    if dropped:
        log.warning("%s/%s agent rules dropped by the SQL gate", dropped, len(rules["rules"]))
    return {"rules": kept}
