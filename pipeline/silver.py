import json
import logging
from pathlib import Path
from typing import Any, Dict, List

from pipeline.observability import now, stage

log = logging.getLogger("pipeline.silver")

TABLE = "silver.tickets"
QUARANTINE = "silver.tickets_quarantine"

CONFIG = Path("config")

DEFAULT_DATE_FORMATS = [
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d",
    "%d-%b-%Y %H:%M",
    "%d-%b-%Y",
    "%m/%d/%Y %I:%M %p",
    "%m/%d/%Y %H:%M:%S",
    "%m/%d/%Y",
    "%m-%d-%Y %H:%M:%S",
    "%m-%d-%Y",
]

SENTINELS = ["", "N/A", "NULL", "null", "None", "???", "TBD", "unknown", "UNKNOWN", "-", "n/a", "asap", "never", "not a date", "00/00/0000", "error", "test"]


def _load(name: str) -> Dict[str, Any]:
    path = CONFIG / name
    return json.loads(path.read_text()) if path.exists() else {}


def _sql_list(values: List[str]) -> str:
    return "[" + ", ".join("'" + v.replace("'", "''") + "'" for v in values) + "]"


def _date_formats() -> List[str]:
    schema = _load("silver_schema.json")
    formats = []
    for col in schema.get("columns", []):
        for fmt in col.get("date_formats", []):
            if fmt not in formats:
                formats.append(fmt)
    return formats or DEFAULT_DATE_FORMATS


def _sentinels() -> List[str]:
    schema = _load("silver_schema.json")
    found = set(SENTINELS)
    for col in schema.get("columns", []):
        found.update(col.get("sentinels", []))
    return sorted(found)


def _build_lookups(con) -> None:
    tax = _load("category_taxonomy.json")
    rows = [
        (m["raw"], m["canonical"], m.get("confidence", "low"), bool(m.get("is_junk")))
        for m in tax.get("mappings", [])
    ]
    con.execute("CREATE OR REPLACE TEMP TABLE _cat_map (raw VARCHAR, canonical VARCHAR, confidence VARCHAR, is_junk BOOLEAN)")
    if rows:
        con.executemany("INSERT INTO _cat_map VALUES (?, ?, ?, ?)", rows)

    people = _load("person_map.json")
    prows = [
        (p["raw"], p["canonical"], bool(p.get("is_system_account")))
        for p in people.get("people", [])
    ]
    con.execute("CREATE OR REPLACE TEMP TABLE _person_map (raw VARCHAR, canonical VARCHAR, is_system BOOLEAN)")
    if prows:
        con.executemany("INSERT INTO _person_map VALUES (?, ?, ?)", prows)

    log.info("loaded lookups: %s category mappings, %s person mappings", len(rows), len(prows))


def _transform_sql(run_id: str) -> str:
    sent = _sql_list(_sentinels())
    fmts = _sql_list(_date_formats())

    def clean(col: str) -> str:
        return f"nullif(nullif(trim(\"{col}\"), ''), 'NULL')"

    def ts(col: str) -> str:
        raw = clean(col)
        return f"""
        CASE
            WHEN {raw} IS NULL OR lower({raw}) IN (SELECT lower(unnest({sent}))) THEN NULL
            WHEN regexp_matches({raw}, '^[0-9]{{10}}$') THEN make_timestamp(CAST({raw} AS BIGINT) * 1000000)
            ELSE try_strptime({raw}, {fmts})
        END::TIMESTAMP"""

    return f"""
CREATE OR REPLACE TEMP TABLE _stage AS
WITH typed AS (
    SELECT
        CASE WHEN regexp_matches(coalesce(trim(ticket_id), ''), '^TKT-[0-9]+$')
             THEN trim(ticket_id) END                                            AS ticket_id,
        {ts('created_at')}                                                       AS created_at,
        {ts('resolved_at')}                                                      AS resolved_at_parsed,
        {clean('category')}                                                      AS category_raw,
        CASE lower(coalesce(trim(priority), ''))
            WHEN 'crit' THEN 'Critical' WHEN 'critical' THEN 'Critical'
            WHEN 'urgent!!!' THEN 'Critical' WHEN 'asap' THEN 'Critical'
            WHEN 'hi' THEN 'High' WHEN 'high' THEN 'High'
            WHEN 'med' THEN 'Medium' WHEN 'medium' THEN 'Medium' WHEN 'normal' THEN 'Medium'
            WHEN 'lo' THEN 'Low' WHEN 'low' THEN 'Low'
        END                                                                      AS priority,
        CASE lower(coalesce(trim(status), ''))
            WHEN 'open' THEN 'Open' WHEN 'in progress' THEN 'In Progress'
            WHEN 'pending vendor' THEN 'Pending Vendor' WHEN 'escalated' THEN 'Escalated'
            WHEN 'resolved' THEN 'Resolved' WHEN 'closed' THEN 'Closed'
        END                                                                      AS status,
        CASE WHEN lower(coalesce(trim(building), '')) IN ('', 'unknown', '???', 'test building')
             THEN NULL ELSE trim(building) END                                   AS building,
        lower(coalesce(trim(building), '')) = 'test building'                     AS building_is_test,
        CASE WHEN length(coalesce(trim(description), '')) < 3
                  OR lower(trim(description)) IN ('null', 'n/a', '.', 'test', 'asdf')
             THEN NULL ELSE trim(description) END                                AS description,
        {clean('submitted_by')}                                                  AS submitted_by_raw,
        {clean('assigned_to')}                                                   AS assigned_to,
        CASE WHEN length(coalesce(trim(resolution_notes), '')) < 3 THEN NULL
             ELSE trim(resolution_notes) END                                     AS resolution_notes,
        try_cast(replace(replace(replace(coalesce(trim(cost), ''), '$', ''), ',', ''), ' ', '') AS DECIMAL(12,2)) AS cost_raw,
        try_cast(trim(sla_hours) AS INTEGER)                                     AS sla_raw,
        _row_hash, _source_file, _source_row_num, _ingested_at, _batch_id
    FROM bronze.tickets_raw
),
enriched AS (
    SELECT
        t.ticket_id,
        t.created_at,
        CASE WHEN t.resolved_at_parsed >= t.created_at THEN t.resolved_at_parsed END AS resolved_at,
        t.resolved_at_parsed IS NOT NULL
             AND t.created_at IS NOT NULL
             AND t.resolved_at_parsed < t.created_at                             AS resolved_at_invalid,
        t.category_raw,
        coalesce(c.canonical, 'Other')                                           AS category,
        coalesce(c.confidence, 'low')                                            AS category_confidence,
        coalesce(c.is_junk, false)                                               AS category_is_junk,
        t.priority,
        t.status,
        t.building,
        t.description,
        t.submitted_by_raw,
        coalesce(p.canonical, t.submitted_by_raw)                                AS submitted_by,
        coalesce(p.is_system, false)                                             AS submitted_by_is_system,
        t.assigned_to,
        t.resolution_notes,
        CASE WHEN t.cost_raw IS NULL OR t.cost_raw < 0 THEN NULL ELSE t.cost_raw END AS cost_usd,
        CASE WHEN t.sla_raw IS NULL OR t.sla_raw <= 0 OR t.sla_raw = 999 THEN NULL
             ELSE t.sla_raw END                                                  AS sla_hours,
        regexp_extract(t.description, '(?:room|suite|desk|conf room)\\s+#?([0-9]{{1,4}})', 1) AS room_number,
        regexp_extract(t.description, '\\b([A-Z]-[0-9]{{3}})\\b', 1)               AS equipment_id,
        t.building_is_test
             OR coalesce(c.is_junk, false)
             OR lower(coalesce(t.submitted_by_raw, '')) = 'test'                 AS is_test_row,
        t._row_hash, t._source_file, t._source_row_num, t._ingested_at, t._batch_id
    FROM typed t
    LEFT JOIN _cat_map c ON c.raw = t.category_raw
    LEFT JOIN _person_map p ON p.raw = t.submitted_by_raw
),
deduped AS (
    SELECT *, row_number() OVER (
        PARTITION BY coalesce(ticket_id, _row_hash)
        ORDER BY created_at DESC NULLS LAST, _source_row_num DESC
    ) AS _rn
    FROM enriched
)
SELECT
    * EXCLUDE (_rn),
    CASE WHEN resolved_at IS NOT NULL AND created_at IS NOT NULL AND resolved_at >= created_at
         THEN round(date_diff('minute', created_at, resolved_at) / 60.0, 2) END  AS resolution_hours,
    status IN ('Resolved', 'Closed')                                             AS is_resolved,
    '{run_id}'                                                                   AS _run_id,
    now()::TIMESTAMP                                                             AS _silver_loaded_at
FROM deduped
WHERE _rn = 1
"""


def _apply_rules(con, run_id: str, rules: List[Dict[str, Any]]) -> List[str]:
    total = con.execute("SELECT count(*) FROM _stage").fetchone()[0]
    blocking = []
    for rule in rules:
        try:
            failed = con.execute(f"SELECT count(*) FROM _stage WHERE NOT ({rule['sql']})").fetchone()[0]
        except Exception as exc:
            log.warning("rule %s skipped (unrunnable): %s", rule["rule_id"], str(exc)[:120])
            continue
        pct = round(100.0 * failed / total, 3) if total else 0.0
        expected = rule.get("expected_fail_pct", 0.0)
        passed = rule["severity"] != "error" or failed == 0
        con.execute(
            "INSERT INTO meta.dq_results VALUES (?, ?, 'silver', ?, ?, ?, ?, ?, ?, ?)",
            [run_id, rule["rule_id"], rule["column"], rule["severity"], failed, total, pct, passed, now()],
        )
        if failed:
            drift = pct - expected
            level = log.warning if abs(drift) > 5 else log.info
            level(
                "DQ %-28s %-5s fail=%s (%.2f%%, expected %.2f%%)",
                rule["rule_id"], rule["severity"], failed, pct, expected,
            )
        if rule["severity"] == "error":
            blocking.append(rule["sql"])
    return blocking


def build(con, run_id: str) -> Dict[str, Any]:
    _build_lookups(con)
    rules = _load("dq_rules.json").get("rules", [])

    with stage(con, run_id, "silver", TABLE) as m:
        con.execute(_transform_sql(run_id))
        m["rows_in"] = con.execute("SELECT count(*) FROM bronze.tickets_raw").fetchone()[0]

        blocking = _apply_rules(con, run_id, rules)
        keep = " AND ".join(f"({sql})" for sql in blocking) if blocking else "true"

        con.execute(f"CREATE OR REPLACE TABLE {TABLE} AS SELECT * FROM _stage WHERE {keep}")
        con.execute(f"CREATE OR REPLACE TABLE {QUARANTINE} AS SELECT * FROM _stage WHERE NOT ({keep})")

        m["rows_out"] = con.execute(f"SELECT count(*) FROM {TABLE}").fetchone()[0]
        m["rows_rejected"] = con.execute(f"SELECT count(*) FROM {QUARANTINE}").fetchone()[0]

    deduped = con.execute("SELECT count(*) FROM bronze.tickets_raw").fetchone()[0] - (
        m["rows_out"] + m["rows_rejected"]
    )
    log.info("silver: %s rows deduplicated, %s quarantined", deduped, m["rows_rejected"])
    return {"metrics": m, "rules_applied": len(rules), "blocking_rules": len(blocking)}
