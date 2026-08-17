import os
from pathlib import Path

import duckdb

SCHEMAS = ("bronze", "silver", "gold", "meta")


def db_path() -> Path:
    return Path(os.getenv("WAREHOUSE_PATH", "warehouse/tickets.duckdb"))

META_DDL = """
CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    run_id        VARCHAR PRIMARY KEY,
    started_at    TIMESTAMP,
    finished_at   TIMESTAMP,
    status        VARCHAR,
    source_file   VARCHAR,
    git_sha       VARCHAR,
    error         VARCHAR
);

CREATE TABLE IF NOT EXISTS meta.layer_metrics (
    run_id        VARCHAR,
    layer         VARCHAR,
    object_name   VARCHAR,
    rows_in       BIGINT,
    rows_out      BIGINT,
    rows_rejected BIGINT,
    duration_ms   BIGINT,
    recorded_at   TIMESTAMP
);

CREATE TABLE IF NOT EXISTS meta.dq_results (
    run_id        VARCHAR,
    rule_id       VARCHAR,
    layer         VARCHAR,
    column_name   VARCHAR,
    severity      VARCHAR,
    failed_rows   BIGINT,
    total_rows    BIGINT,
    fail_pct      DOUBLE,
    passed        BOOLEAN,
    recorded_at   TIMESTAMP
);

CREATE TABLE IF NOT EXISTS meta.agent_runs (
    agent         VARCHAR,
    model         VARCHAR,
    prompt_version VARCHAR,
    input_tokens  BIGINT,
    output_tokens BIGINT,
    cost_usd      DOUBLE,
    latency_ms    BIGINT,
    cache_hits    BIGINT,
    llm_calls     BIGINT,
    artifact_path VARCHAR,
    ran_at        TIMESTAMP
);

CREATE TABLE IF NOT EXISTS meta.column_tags (
    table_name    VARCHAR,
    column_name   VARCHAR,
    domain        VARCHAR,
    sensitivity   VARCHAR,
    pii           BOOLEAN,
    rationale     VARCHAR,
    tagged_at     TIMESTAMP
);
"""


def connect(read_only: bool = False) -> duckdb.DuckDBPyConnection:
    path = db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path), read_only=read_only)
    if not read_only:
        for schema in SCHEMAS:
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        con.execute(META_DDL)
    return con
