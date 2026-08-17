import os
from pathlib import Path

import pytest

SOURCE = Path("data/raw_tickets.csv")


@pytest.fixture(scope="module")
def con(tmp_path_factory):
    os.environ["WAREHOUSE_PATH"] = str(tmp_path_factory.mktemp("wh") / "test.duckdb")
    from pipeline import bronze, db, gold, silver
    from pipeline.observability import new_run_id, setup_logging

    setup_logging("WARNING")
    connection = db.connect()
    run_id = new_run_id()
    connection.execute(
        "INSERT INTO meta.pipeline_runs VALUES (?, now(), NULL, 'RUNNING', 'test', 'test', NULL)", [run_id]
    )
    bronze.load(connection, run_id, SOURCE)
    silver.build(connection, run_id)
    gold.build(connection, run_id)
    yield connection
    connection.close()


def count(con, table):
    return con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]


def test_bronze_loses_nothing(con):
    assert count(con, "bronze.tickets_raw") == 10280


def test_bronze_is_idempotent(con):
    from pipeline import bronze
    from pipeline.observability import new_run_id

    before = count(con, "bronze.tickets_raw")
    run_id = new_run_id()
    con.execute(
        "INSERT INTO meta.pipeline_runs VALUES (?, now(), NULL, 'RUNNING', 'test', 'test', NULL)", [run_id]
    )
    bronze.load(con, run_id, SOURCE)
    assert count(con, "bronze.tickets_raw") == before


def test_bronze_carries_lineage(con):
    row = con.execute(
        "SELECT _source_file, _source_file_sha256, _row_hash, _ingested_at, _batch_id "
        "FROM bronze.tickets_raw LIMIT 1"
    ).fetchone()
    assert all(v is not None for v in row)
    assert con.execute(
        "SELECT count(DISTINCT _row_hash) FROM bronze.tickets_raw"
    ).fetchone()[0] == 10280


def test_silver_conserves_rows(con):
    assert count(con, "silver.tickets") + count(con, "silver.tickets_quarantine") == count(
        con, "bronze.tickets_raw"
    )


def test_silver_is_deterministic(con):
    from pipeline import silver
    from pipeline.observability import new_run_id

    before = count(con, "silver.tickets")
    run_id = new_run_id()
    con.execute(
        "INSERT INTO meta.pipeline_runs VALUES (?, now(), NULL, 'RUNNING', 'test', 'test', NULL)", [run_id]
    )
    silver.build(con, run_id)
    assert count(con, "silver.tickets") == before


def test_ticket_id_unique(con):
    dupes = con.execute(
        "SELECT count(*) FROM (SELECT ticket_id FROM silver.tickets "
        "GROUP BY 1 HAVING count(*) > 1)"
    ).fetchone()[0]
    assert dupes == 0


@pytest.mark.parametrize(
    "raw,expected",
    [
        ("2024-10-24 14:32:10", "2024-10-24 14:32:10"),
        ("2024-07-25T18:27:44", "2024-07-25 18:27:44"),
        ("12-Feb-2025 03:21", "2025-02-12 03:21:00"),
        ("10/27/2024 04:29 PM", "2024-10-27 16:29:00"),
        ("10-25-2024 04:38:18", "2024-10-25 04:38:18"),
        ("2025-02-23", "2025-02-23 00:00:00"),
    ],
)
def test_date_formats_parse(con, raw, expected):
    from pipeline.silver import _date_formats, _sql_list

    got = con.execute(
        f"SELECT try_strptime(?, {_sql_list(_date_formats())})::TIMESTAMP", [raw]
    ).fetchone()[0]
    assert str(got) == expected


def test_epoch_dates_parse(con):
    got = con.execute("SELECT count(*) FROM silver.tickets WHERE created_at IS NOT NULL").fetchone()[0]
    assert got > 10000


def test_sentinels_become_null(con):
    bad_cost = con.execute("SELECT count(*) FROM silver.tickets WHERE cost_usd < 0").fetchone()[0]
    bad_sla = con.execute(
        "SELECT count(*) FROM silver.tickets WHERE sla_hours IS NOT NULL "
        "AND sla_hours NOT BETWEEN 1 AND 720"
    ).fetchone()[0]
    assert bad_cost == 0 and bad_sla == 0


def test_no_negative_durations(con):
    assert con.execute(
        "SELECT count(*) FROM silver.tickets WHERE resolution_hours < 0"
    ).fetchone()[0] == 0


def test_categories_are_canonical(con):
    import json

    taxonomy = {
        c["canonical"] for c in json.loads(Path("config/category_taxonomy.json").read_text())["categories"]
    }
    found = {r[0] for r in con.execute("SELECT DISTINCT category FROM silver.tickets").fetchall()}
    assert found <= taxonomy


def test_test_rows_quarantined(con):
    assert con.execute("SELECT count(*) FROM silver.tickets WHERE is_test_row").fetchone()[0] == 0


def test_gold_fact_matches_silver(con):
    assert count(con, "gold.fct_ticket_resolution") == count(con, "silver.tickets")


def test_gold_aggregates_reconcile(con):
    fact = con.execute(
        "SELECT count(*) FROM gold.fct_ticket_resolution WHERE created_month IS NOT NULL"
    ).fetchone()[0]
    agg = con.execute("SELECT sum(tickets) FROM gold.agg_sla_performance").fetchone()[0]
    assert fact == agg

    total = con.execute("SELECT sum(tickets_assigned) FROM gold.agg_vendor_scorecard").fetchone()[0]
    assert total == count(con, "gold.fct_ticket_resolution")


def test_sla_compliance_is_null_safe(con):
    bad = con.execute(
        "SELECT count(*) FROM gold.agg_sla_performance "
        "WHERE sla_measurable = 0 AND sla_compliance_pct IS NOT NULL"
    ).fetchone()[0]
    assert bad == 0


def test_observability_recorded(con):
    assert count(con, "meta.layer_metrics") > 0
    assert count(con, "meta.dq_results") > 0
