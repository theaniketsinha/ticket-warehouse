"""Deterministic stand-in for `make agents`.

Produces the same config/ artifacts the LLM agents produce, using hand-written
rules instead of model calls, so the pipeline runs end-to-end with no API key.
`make agents` overwrites these with live agent output.
"""
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pipeline import db
from agents.profiler import distinct_values

CONFIG = Path("config")

TAXONOMY = [
    ("Fire Safety", "Fire detection, suppression and life-safety equipment.",
     ["fire", "sprinkler", "smoke detector", "extinguisher", "emergency exit", "alarm going off"]),
    ("Elevator", "Elevators, lifts and escalators.",
     ["elevator", "lift", "escalator", "vertical transport"]),
    ("Pest Control", "Insect, rodent and bird infestations.",
     ["pest", "exterminator", "bug", "cockroach", "wasp", "rodent", "bird droppings", "insect"]),
    ("HVAC", "Heating, ventilation, air conditioning and temperature complaints.",
     ["hvac", "a/c", "air conditioning", "heating", "cooling", "climate", "temperature",
      "thermostat", "cold", "room temp", "cycling on and off"]),
    ("Plumbing", "Water supply, drainage, leaks and sanitary fixtures.",
     ["plumb", "water", "pipe", "leak", "toilet", "faucet", "sink", "hot water"]),
    ("Electrical", "Power distribution, lighting and electrical fixtures.",
     ["electric", "elec", "power", "outlet", "breaker", "lighting", "exit sign burnt"]),
    ("Security", "Physical security, access control and surveillance.",
     ["security", "access control", "badge", "access card", "camera"]),
    ("IT/Network", "Network connectivity, wifi and end-user IT support.",
     ["network", "wifi", "connectivity", "vpn", "it support", "it/network"]),
    ("Housekeeping", "Cleaning, waste removal and restroom servicing.",
     ["clean", "janitor", "housekeep", "trash", "carpet", "restroom", "serviced today"]),
    ("General Maintenance", "Building fabric, furniture and uncategorised upkeep.",
     ["maintenance", "general", "furniture", "window", "chair", "door"]),
    ("Other", "Catch-all for values that name no recognisable service line.", []),
]

JUNK = {"test", "asdf", "delete me"}

SHORT_KEYWORDS = {"ac", "it", "elec", "cold", "lift", "pest", "fire", "power", "water"}


def classify(value: str):
    text = value.strip().lower()
    if text in JUNK:
        return "Other", "high", True
    if re.fullmatch(r"a/?c", text):
        return "HVAC", "high", False
    for canonical, _, keywords in TAXONOMY:
        for kw in keywords:
            hit = (
                re.search(rf"\b{re.escape(kw)}\b", text)
                if kw in SHORT_KEYWORDS
                else kw in text
            )
            if hit:
                return canonical, "high" if len(text) < 30 else "medium", False
    return "Other", "low", False


def build_taxonomy(con):
    values = distinct_values(con, "bronze.tickets_raw", "category")
    mappings = []
    for v in values:
        canonical, confidence, is_junk = classify(v["value"])
        mappings.append({
            "raw": v["value"],
            "canonical": canonical,
            "confidence": confidence,
            "is_description": len(v["value"]) > 30,
            "is_junk": is_junk,
            "row_count": v["count"],
        })
    return {
        "categories": [
            {"canonical": c, "definition": d, "keywords": k} for c, d, k in TAXONOMY
        ],
        "mappings": mappings,
    }


def build_person_map(con):
    values = distinct_values(con, "bronze.tickets_raw", "submitted_by")
    surnames = {}
    for v in values:
        raw = v["value"]
        if raw.lower() in {"admin", "system", "test"}:
            continue
        parts = raw.replace(".", ". ").split()
        if len(parts) >= 2:
            surnames.setdefault(parts[-1].lower(), []).append(raw)

    canonical_by_surname = {}
    for surname, variants in surnames.items():
        full = [v for v in variants if not re.match(r"^[A-Za-z]\.", v)]
        best = max(full or variants, key=len)
        canonical_by_surname[surname] = best.title()

    people = []
    for v in values:
        raw = v["value"]
        if raw.lower() in {"admin", "system", "test"}:
            people.append({"raw": raw, "canonical": raw, "is_system_account": True})
            continue
        parts = raw.replace(".", ". ").split()
        surname = parts[-1].lower() if len(parts) >= 2 else raw.lower()
        people.append({
            "raw": raw,
            "canonical": canonical_by_surname.get(surname, raw.title()),
            "is_system_account": False,
        })
    return {"people": people}


def main():
    CONFIG.mkdir(exist_ok=True)
    con = db.connect()
    try:
        (CONFIG / "category_taxonomy.json").write_text(json.dumps(build_taxonomy(con), indent=2))
        (CONFIG / "person_map.json").write_text(json.dumps(build_person_map(con), indent=2))
    finally:
        con.close()
    print("seeded config/category_taxonomy.json and config/person_map.json")


if __name__ == "__main__":
    main()
