import json
import logging
from pathlib import Path
from typing import Any, Dict, List

from agents import prompts
from agents.profiler import distinct_values

log = logging.getLogger("agents.classifier")

ARTIFACT = Path("config/category_taxonomy.json")
PERSON_ARTIFACT = Path("config/person_map.json")

CHUNK = 40

TAXONOMY_SCHEMA = {
    "type": "object",
    "properties": {
        "categories": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "canonical": {"type": "string"},
                    "definition": {"type": "string"},
                    "keywords": {"type": "array", "items": {"type": "string"}},
                },
                "required": ["canonical", "definition", "keywords"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["categories"],
    "additionalProperties": False,
}

MAPPING_SCHEMA = {
    "type": "object",
    "properties": {
        "mappings": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "index": {"type": "integer"},
                    "canonical": {"type": "string"},
                    "confidence": {"type": "string", "enum": ["high", "medium", "low"]},
                    "is_description": {"type": "boolean"},
                    "is_junk": {"type": "boolean"},
                },
                "required": ["index", "canonical", "confidence", "is_description", "is_junk"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["mappings"],
    "additionalProperties": False,
}

PERSON_SCHEMA = {
    "type": "object",
    "properties": {
        "people": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "raw": {"type": "string"},
                    "canonical": {"type": "string"},
                    "is_system_account": {"type": "boolean"},
                },
                "required": ["raw", "canonical", "is_system_account"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["people"],
    "additionalProperties": False,
}

PERSON_SYSTEM = """\
You resolve person identities in a facilities ticketing system.

Given every distinct raw value of a `submitted_by` column, map each to one canonical
"Firstname Lastname". Variants differ by casing, initials, and nicknames — "M. Johnson",
"Mike Johnson" and "michael johnson" are the same person, canonicalised to the fullest
unambiguous form. Values like "admin", "system" and "test" are not people: map them to
themselves and set is_system_account true.

Return one entry per input value, none skipped. Output only the JSON matching the schema.
"""


def build_taxonomy(con, llm, table: str = "bronze.tickets_raw") -> Dict[str, Any]:
    values = distinct_values(con, table, "category")
    log.info("category: %s distinct values across %s rows", len(values), sum(v["count"] for v in values))

    taxonomy = llm.json(
        prompts.TAXONOMY_AGENT_SYSTEM,
        "Distinct raw category values with frequencies:\n"
        + json.dumps([[v["value"][:80], v["count"]] for v in values], indent=0),
        TAXONOMY_SCHEMA,
    )
    canon = [c["canonical"] for c in taxonomy["categories"]]
    log.info("taxonomy: %s", canon)

    mappings: List[Dict[str, Any]] = []
    tax_text = json.dumps(taxonomy["categories"], indent=1)
    for start in range(0, len(values), CHUNK):
        chunk = values[start : start + CHUNK]
        payload = "\n".join(f"{i}. {v['value'][:200]}" for i, v in enumerate(chunk))
        out = llm.json(
            prompts.CLASSIFIER_AGENT_SYSTEM,
            f"Taxonomy:\n{tax_text}\n\nRaw values to map:\n{payload}",
            MAPPING_SCHEMA,
            effort="medium",
        )
        for m in out["mappings"]:
            if m["index"] >= len(chunk):
                continue
            m["raw"] = chunk[m["index"]]["value"]
            m["row_count"] = chunk[m["index"]]["count"]
            if m["canonical"] not in canon:
                log.warning("agent returned unknown category %r -> Other", m["canonical"])
                m["canonical"] = "Other"
                m["confidence"] = "low"
            mappings.append(m)

    missing = {v["value"] for v in values} - {m["raw"] for m in mappings}
    for raw in missing:
        log.warning("no mapping returned for %r -> Other", raw[:50])
        mappings.append(
            {"raw": raw, "canonical": "Other", "confidence": "low", "is_description": False, "is_junk": False, "row_count": 0}
        )

    artifact = {"categories": taxonomy["categories"], "mappings": mappings}
    ARTIFACT.parent.mkdir(parents=True, exist_ok=True)
    ARTIFACT.write_text(json.dumps(artifact, indent=2))
    log.info("mapped %s raw values -> %s canonical categories", len(mappings), len(canon))
    return artifact


def build_person_map(con, llm, table: str = "bronze.tickets_raw") -> Dict[str, Any]:
    values = distinct_values(con, table, "submitted_by")
    result = llm.json(
        PERSON_SYSTEM,
        "Distinct submitted_by values:\n" + json.dumps([v["value"] for v in values], indent=0),
        PERSON_SCHEMA,
        effort="medium",
    )
    known = {p["raw"] for p in result["people"]}
    for v in values:
        if v["value"] not in known:
            result["people"].append(
                {"raw": v["value"], "canonical": v["value"], "is_system_account": False}
            )
    PERSON_ARTIFACT.write_text(json.dumps(result, indent=2))
    n_canon = len({p["canonical"] for p in result["people"]})
    log.info("resolved %s raw names -> %s people", len(result["people"]), n_canon)
    return result
