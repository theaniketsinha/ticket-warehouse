import json
import logging
import re
from pathlib import Path
from typing import Any, Dict

from agents import prompts

log = logging.getLogger("agents.gold")

ARTIFACT = Path("config/gold_models.json")

FORBIDDEN = re.compile(r"\b(drop|delete|truncate|update|insert|attach|copy)\b", re.I)

SCHEMA = {
    "type": "object",
    "properties": {
        "models": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "name": {"type": "string"},
                    "grain": {"type": "string"},
                    "consumer": {"type": "string"},
                    "business_question": {"type": "string"},
                    "justification": {"type": "string"},
                    "sql": {"type": "string"},
                },
                "required": ["name", "grain", "consumer", "business_question", "justification", "sql"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["models"],
    "additionalProperties": False,
}


def silver_columns(con) -> str:
    rows = con.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema='silver' AND table_name='tickets' ORDER BY ordinal_position"
    ).fetchall()
    return json.dumps([{"name": c, "type": t} for c, t in rows], indent=1)


def propose_models(con, llm) -> Dict[str, Any]:
    result = llm.json(
        prompts.GOLD_AGENT_SYSTEM,
        f"silver.tickets columns:\n{silver_columns(con)}",
        SCHEMA,
    )
    ARTIFACT.parent.mkdir(parents=True, exist_ok=True)
    ARTIFACT.write_text(json.dumps(result, indent=2))
    log.info("proposed %s gold models -> %s", len(result["models"]), ARTIFACT)
    return result


def validate_models(con, models: Dict[str, Any]) -> Dict[str, Any]:
    kept = []
    for m in models["models"]:
        sql = m["sql"].strip()
        body = re.sub(r"^CREATE OR REPLACE TABLE\s+\S+\s+AS\s+", "", sql, flags=re.I)
        if not re.match(r"^CREATE OR REPLACE TABLE\s+gold\.", sql, re.I):
            log.warning("rejected %s: not a CREATE OR REPLACE TABLE gold.* statement", m["name"])
            continue
        if FORBIDDEN.search(body):
            log.warning("rejected %s: contains a forbidden statement", m["name"])
            continue
        try:
            con.execute(f"EXPLAIN {body}")
            kept.append(m)
        except Exception as exc:
            log.warning("rejected %s (SQL does not plan): %s", m["name"], str(exc)[:150])
    dropped = len(models["models"]) - len(kept)
    if dropped:
        log.warning("%s/%s agent gold models dropped by the SQL gate", dropped, len(models["models"]))
    return {"models": kept}
