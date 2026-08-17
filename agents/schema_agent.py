import json
import logging
from pathlib import Path
from typing import Any, Dict

from agents import prompts
from agents.profiler import compact, profile_table

log = logging.getLogger("agents.schema")

ARTIFACT = Path("config/silver_schema.json")
TAGS_ARTIFACT = Path("config/column_tags.json")

SCHEMA = {
    "type": "object",
    "properties": {
        "table": {"type": "string"},
        "columns": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "source_column": {"type": "string"},
                    "silver_column": {"type": "string"},
                    "type": {"type": "string"},
                    "nullable": {"type": "boolean"},
                    "confidence": {"type": "string", "enum": ["high", "medium", "low"]},
                    "rationale": {"type": "string"},
                    "sentinels": {"type": "array", "items": {"type": "string"}},
                    "date_formats": {"type": "array", "items": {"type": "string"}},
                },
                "required": [
                    "source_column", "silver_column", "type", "nullable",
                    "confidence", "rationale", "sentinels", "date_formats",
                ],
                "additionalProperties": False,
            },
        },
        "primary_key": {"type": "string"},
        "notes": {"type": "string"},
    },
    "required": ["table", "columns", "primary_key", "notes"],
    "additionalProperties": False,
}

DRIFT_SCHEMA = {
    "type": "object",
    "properties": {
        "has_drift": {"type": "boolean"},
        "changes": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "column": {"type": "string"},
                    "change_type": {
                        "type": "string",
                        "enum": ["added", "removed", "type_widened", "type_narrowed", "semantics_changed"],
                    },
                    "risk": {"type": "string", "enum": ["low", "medium", "high"]},
                    "auto_apply": {"type": "boolean"},
                    "migration_sql": {"type": "string"},
                    "review_note": {"type": "string"},
                },
                "required": ["column", "change_type", "risk", "auto_apply", "migration_sql", "review_note"],
                "additionalProperties": False,
            },
        },
    },
    "required": ["has_drift", "changes"],
    "additionalProperties": False,
}

TAGS_SCHEMA = {
    "type": "object",
    "properties": {
        "columns": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "column": {"type": "string"},
                    "domain": {"type": "string"},
                    "sensitivity": {
                        "type": "string",
                        "enum": ["public", "internal", "confidential", "restricted"],
                    },
                    "pii": {"type": "boolean"},
                    "rationale": {"type": "string"},
                },
                "required": ["column", "domain", "sensitivity", "pii", "rationale"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["columns"],
    "additionalProperties": False,
}


def propose_schema(con, llm, table: str = "bronze.tickets_raw") -> Dict[str, Any]:
    prof = profile_table(con, table)
    result = llm.json(
        prompts.SCHEMA_AGENT_SYSTEM,
        f"Bronze table profile:\n{compact(prof)}",
        SCHEMA,
    )
    ARTIFACT.parent.mkdir(parents=True, exist_ok=True)
    ARTIFACT.write_text(json.dumps(result, indent=2))
    log.info("proposed %s silver columns -> %s", len(result["columns"]), ARTIFACT)
    return result


def detect_drift(con, llm, table: str = "bronze.tickets_raw") -> Dict[str, Any]:
    if not ARTIFACT.exists():
        return {"has_drift": False, "changes": []}
    contract = json.loads(ARTIFACT.read_text())
    prof = profile_table(con, table)
    observed = [
        {"column": c["column"], "distinct": c["distinct_count"], "null_pct": c["null_pct"]}
        for c in prof["columns"]
    ]
    result = llm.json(
        prompts.DRIFT_AGENT_SYSTEM,
        "Committed silver contract:\n"
        + json.dumps([{k: c[k] for k in ("source_column", "type", "nullable")} for c in contract["columns"]], indent=1)
        + "\n\nObserved bronze columns:\n"
        + json.dumps(observed, indent=1),
        DRIFT_SCHEMA,
    )
    if result["has_drift"]:
        for c in result["changes"]:
            log.warning("DRIFT %s (%s, risk=%s, auto=%s)", c["column"], c["change_type"], c["risk"], c["auto_apply"])
    return result


def tag_columns(con, llm, table: str = "bronze.tickets_raw") -> Dict[str, Any]:
    prof = profile_table(con, table)
    payload = [
        {
            "column": c["column"],
            "distinct_count": c["distinct_count"],
            "samples": [v["value"] for v in c["top_values"][:5]],
        }
        for c in prof["columns"]
    ]
    result = llm.json(
        prompts.TAGGING_AGENT_SYSTEM,
        f"Columns landing in bronze table {table}:\n{json.dumps(payload, indent=1)}",
        TAGS_SCHEMA,
    )
    TAGS_ARTIFACT.write_text(json.dumps(result, indent=2))
    log.info("tagged %s columns -> %s", len(result["columns"]), TAGS_ARTIFACT)
    return result
