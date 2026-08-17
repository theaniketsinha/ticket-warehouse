import hashlib
import logging
from pathlib import Path
from typing import List

from pipeline.observability import stage

log = logging.getLogger("pipeline.bronze")

TABLE = "bronze.tickets_raw"
LINEAGE_COLS = ["_source_file", "_source_file_sha256", "_source_row_num", "_ingested_at", "_row_hash", "_batch_id"]


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _read_csv_expr(path: Path) -> str:
    return f"read_csv('{path.as_posix()}', all_varchar=true, header=true, sample_size=-1)"


def _source_columns(con, path: Path) -> List[str]:
    rows = con.execute(f"DESCRIBE SELECT * FROM {_read_csv_expr(path)}").fetchall()
    return [r[0] for r in rows]


def _existing_columns(con) -> List[str]:
    exists = con.execute(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema='bronze' AND table_name='tickets_raw'"
    ).fetchone()[0]
    if not exists:
        return []
    rows = con.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema='bronze' AND table_name='tickets_raw' ORDER BY ordinal_position"
    ).fetchall()
    return [r[0] for r in rows if r[0] not in LINEAGE_COLS]


def reconcile_schema(con, source_cols: List[str]) -> dict:
    current = _existing_columns(con)
    if not current:
        cols_ddl = ",\n    ".join(f'"{c}" VARCHAR' for c in source_cols)
        con.execute(f"""
            CREATE TABLE {TABLE} (
                {cols_ddl},
                _source_file VARCHAR,
                _source_file_sha256 VARCHAR,
                _source_row_num BIGINT,
                _ingested_at TIMESTAMP,
                _row_hash VARCHAR,
                _batch_id VARCHAR
            )
        """)
        con.execute(f"CREATE INDEX IF NOT EXISTS idx_bronze_hash ON {TABLE}(_row_hash)")
        log.info("created %s with %d source columns", TABLE, len(source_cols))
        return {"added": [], "missing": [], "created": True}

    added = [c for c in source_cols if c not in current]
    missing = [c for c in current if c not in source_cols]
    for c in added:
        con.execute(f'ALTER TABLE {TABLE} ADD COLUMN "{c}" VARCHAR')
        log.warning("SCHEMA DRIFT: new source column '%s' added to bronze as VARCHAR", c)
    for c in missing:
        log.warning("SCHEMA DRIFT: column '%s' absent from source file, will land NULL", c)
    return {"added": added, "missing": missing, "created": False}


def load(con, run_id: str, path: Path) -> dict:
    path = Path(path)
    source_cols = _source_columns(con, path)
    drift = reconcile_schema(con, source_cols)
    target_cols = _existing_columns(con)
    file_sha = _file_sha256(path)

    hash_expr = "md5(" + " || chr(31) || ".join(f'coalesce("{c}", chr(30))' for c in source_cols) + ")"
    select_cols = ",\n            ".join(f'"{c}"' if c in source_cols else f'NULL AS "{c}"' for c in target_cols)

    with stage(con, run_id, "bronze", TABLE) as m:
        con.execute(f"""
            CREATE OR REPLACE TEMP TABLE _incoming AS
            SELECT
                {select_cols},
                '{path.name}' AS _source_file,
                '{file_sha}' AS _source_file_sha256,
                row_number() OVER () AS _source_row_num,
                now()::TIMESTAMP AS _ingested_at,
                {hash_expr} AS _row_hash,
                '{run_id}' AS _batch_id
            FROM {_read_csv_expr(path)}
        """)
        m["rows_in"] = con.execute("SELECT count(*) FROM _incoming").fetchone()[0]

        con.execute(f"""
            INSERT INTO {TABLE}
            SELECT i.* FROM _incoming i
            WHERE NOT EXISTS (SELECT 1 FROM {TABLE} b WHERE b._row_hash = i._row_hash)
        """)
        m["rows_out"] = con.execute(f"SELECT count(*) FROM {TABLE} WHERE _batch_id = '{run_id}'").fetchone()[0]
        m["rows_rejected"] = m["rows_in"] - m["rows_out"]

    if m["rows_rejected"]:
        log.info("skipped %s rows already present (idempotent replay)", m["rows_rejected"])
    return {"drift": drift, "metrics": m, "source_columns": source_cols}
