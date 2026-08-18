import json
import logging
import re
from pathlib import Path
from typing import Any, Dict

from pipeline.observability import stage

log = logging.getLogger("pipeline.gold")

ARTIFACT = Path("config/gold_models.json")
FORBIDDEN = re.compile(r"\b(drop|delete|truncate|update|insert|attach|copy)\b", re.I)


def build(con, run_id: str) -> Dict[str, Any]:
    if not ARTIFACT.exists():
        raise FileNotFoundError(f"{ARTIFACT} missing - run `make agents` to generate it")

    models = json.loads(ARTIFACT.read_text())["models"]
    built = []
    for model in models:
        name = model["name"]
        sql = model["sql"].strip()
        body = re.sub(r"^CREATE OR REPLACE TABLE\s+\S+\s+AS\s+", "", sql, flags=re.I)
        if not re.match(r"^CREATE OR REPLACE TABLE\s+gold\.", sql, re.I) or FORBIDDEN.search(body):
            raise ValueError(f"gold model {name} failed the safety gate")

        with stage(con, run_id, "gold", f"gold.{name}") as m:
            m["rows_in"] = con.execute("SELECT count(*) FROM silver.tickets").fetchone()[0]
            con.execute(sql)
            m["rows_out"] = con.execute(f"SELECT count(*) FROM gold.{name}").fetchone()[0]
        built.append(name)

    return {"models": built}
