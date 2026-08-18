import argparse
import json
import logging
import sys
from pathlib import Path

from pipeline import bronze, db, gold, silver
from pipeline.observability import now, pipeline_run, setup_logging

log = logging.getLogger("pipeline")

DEFAULT_SOURCE = Path("data/raw_tickets.csv")


def run_pipeline(source: Path, layers: str) -> None:
    con = db.connect()
    try:
        with pipeline_run(con, str(source)) as run_id:
            if layers in ("all", "bronze"):
                bronze.load(con, run_id, source)
            if layers in ("all", "silver"):
                silver.build(con, run_id)
            if layers in ("all", "gold"):
                gold.build(con, run_id)
        report(con)
    finally:
        con.close()


def run_agents(which: str) -> None:
    from agents import classifier_agent, dq_agent, gold_agent, schema_agent
    from agents.llm import LLM
    from agents.prompts import PROMPT_VERSION

    con = db.connect()
    llm = LLM(prompt_version=PROMPT_VERSION)
    try:
        if con.execute("SELECT count(*) FROM bronze.tickets_raw").fetchone()[0] == 0:
            log.error("bronze is empty - run `python -m pipeline.main run --layers bronze` first")
            sys.exit(1)

        if which in ("all", "schema"):
            schema_agent.propose_schema(con, llm)
            schema_agent.tag_columns(con, llm)
            _record(con, llm, "schema_agent", "config/silver_schema.json")
        if which in ("all", "classify"):
            classifier_agent.build_taxonomy(con, llm)
            classifier_agent.build_person_map(con, llm)
            _record(con, llm, "classifier_agent", "config/category_taxonomy.json")
        if which in ("all", "dq"):
            dq_agent.propose_rules(con, llm)
            _record(con, llm, "dq_agent", "config/dq_rules.json")
        if which in ("all", "gold"):
            if con.execute(
                "SELECT count(*) FROM information_schema.tables "
                "WHERE table_schema='silver' AND table_name='tickets'"
            ).fetchone()[0] == 0:
                log.error("silver.tickets missing - run the silver layer before the gold agent")
                sys.exit(1)
            models = gold_agent.propose_models(con, llm)
            kept = gold_agent.validate_models(con, models)
            Path("config/gold_models.json").write_text(json.dumps(kept, indent=2))
            _record(con, llm, "gold_agent", "config/gold_models.json")

        log.info("agent usage: %s", json.dumps(llm.usage.summary()))
    finally:
        con.close()


_last_usage = {}


def _record(con, llm, agent: str, artifact: str) -> None:
    u = llm.usage
    prev = _last_usage
    delta = {
        k: getattr(u, k) - prev.get(k, 0)
        for k in ("input_tokens", "output_tokens", "cache_hits", "calls", "latency_ms")
    }
    cost_delta = u.cost_usd - prev.get("cost_usd", 0.0)
    _last_usage.update(
        {k: getattr(u, k) for k in ("input_tokens", "output_tokens", "cache_hits", "calls", "latency_ms")},
        cost_usd=u.cost_usd,
    )
    con.execute(
        "INSERT INTO meta.agent_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [agent, u.summary()["model"], "v1", delta["input_tokens"], delta["output_tokens"],
         round(cost_delta, 4), delta["latency_ms"], delta["cache_hits"], delta["calls"], artifact, now()],
    )


def print_ddl() -> None:
    schema = json.loads(Path("config/silver_schema.json").read_text())
    cols = ",\n".join(
        f'    {c["silver_column"]:<24} {c["type"]}{"" if c["nullable"] else " NOT NULL"}'
        for c in schema["columns"]
    )
    print(f"-- DDL generated from config/silver_schema.json")
    print(f"-- primary key: {schema['primary_key']}")
    print(f"CREATE TABLE {schema['table']} (\n{cols}\n);\n")
    print("-- transformation SQL generated from the same artifact (bronze -> silver):")
    from pipeline.silver import _transform_sql

    print(_transform_sql("<run_id>"))


def report(con) -> None:
    print("\n" + "=" * 74)
    rows = con.execute("""
        SELECT layer, object_name, rows_in, rows_out, rows_rejected, duration_ms
        FROM meta.layer_metrics
        WHERE run_id = (SELECT run_id FROM meta.pipeline_runs ORDER BY started_at DESC LIMIT 1)
        ORDER BY recorded_at
    """).fetchall()
    print(f"{'LAYER':<8}{'OBJECT':<34}{'IN':>8}{'OUT':>8}{'REJ':>7}{'MS':>7}")
    for layer, obj, rin, rout, rej, ms in rows:
        print(f"{layer:<8}{obj:<34}{rin:>8}{rout:>8}{rej:>7}{ms:>7}")

    failed = con.execute("""
        SELECT rule_id, severity, failed_rows, fail_pct FROM meta.dq_results
        WHERE run_id = (SELECT run_id FROM meta.pipeline_runs ORDER BY started_at DESC LIMIT 1)
          AND failed_rows > 0 ORDER BY failed_rows DESC LIMIT 10
    """).fetchall()
    if failed:
        print(f"\n{'DQ RULE':<34}{'SEV':<7}{'FAILED':>8}{'PCT':>8}")
        for rid, sev, n, pct in failed:
            print(f"{rid:<34}{sev:<7}{n:>8}{pct:>7.2f}%")
    print("=" * 74 + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(prog="pipeline", description="Medallion pipeline for support tickets")
    parser.add_argument("command", choices=["run", "agents", "report", "drift", "ddl"])
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    parser.add_argument("--layers", default="all", choices=["all", "bronze", "silver", "gold"])
    parser.add_argument("--agent", default="all", choices=["all", "schema", "dq", "classify", "gold"])
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args()

    setup_logging(args.log_level)

    if args.command == "run":
        run_pipeline(args.source, args.layers)
    elif args.command == "agents":
        run_agents(args.agent)
    elif args.command == "report":
        con = db.connect(read_only=False)
        report(con)
        con.close()
    elif args.command == "ddl":
        print_ddl()
    elif args.command == "drift":
        from agents.llm import LLM
        from agents.schema_agent import detect_drift

        con = db.connect()
        result = detect_drift(con, LLM())
        print(json.dumps(result, indent=2))
        con.close()


if __name__ == "__main__":
    main()
