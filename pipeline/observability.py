import logging
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

log = logging.getLogger("pipeline")


def setup_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s", "%H:%M:%S"))
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)


def now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def git_sha() -> str:
    try:
        out = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, timeout=5)
        return out.stdout.strip() or "unversioned"
    except Exception:
        return "unversioned"


def new_run_id() -> str:
    return f"run_{now():%Y%m%dT%H%M%S}_{uuid.uuid4().hex[:6]}"


@contextmanager
def pipeline_run(con, source_file: str):
    run_id = new_run_id()
    started = now()
    con.execute(
        "INSERT INTO meta.pipeline_runs VALUES (?, ?, NULL, 'RUNNING', ?, ?, NULL)",
        [run_id, started, source_file, git_sha()],
    )
    log.info("run %s started | source=%s", run_id, source_file)
    try:
        yield run_id
    except Exception as exc:
        con.execute(
            "UPDATE meta.pipeline_runs SET finished_at=?, status='FAILED', error=? WHERE run_id=?",
            [now(), str(exc)[:1000], run_id],
        )
        log.error("run %s FAILED: %s", run_id, exc)
        raise
    else:
        con.execute(
            "UPDATE meta.pipeline_runs SET finished_at=?, status='SUCCESS' WHERE run_id=?", [now(), run_id]
        )
        log.info("run %s finished in %.1fs", run_id, (now() - started).total_seconds())


@contextmanager
def stage(con, run_id: str, layer: str, object_name: str):
    t0 = time.perf_counter()
    counts = {"rows_in": 0, "rows_out": 0, "rows_rejected": 0}
    log.info("[%s] %s -> start", layer, object_name)
    yield counts
    ms = int((time.perf_counter() - t0) * 1000)
    con.execute(
        "INSERT INTO meta.layer_metrics VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [run_id, layer, object_name, counts["rows_in"], counts["rows_out"], counts["rows_rejected"], ms, now()],
    )
    log.info(
        "[%s] %s -> in=%s out=%s rejected=%s (%sms)",
        layer, object_name, counts["rows_in"], counts["rows_out"], counts["rows_rejected"], ms,
    )
