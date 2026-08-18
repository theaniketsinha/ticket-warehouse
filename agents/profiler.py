import json
from typing import Any, Dict, List

SENTINELS = ("", "N/A", "NULL", "null", "None", "???", "TBD", "unknown", "-", "n/a")


def profile_column(con, table: str, column: str, top_k: int = 20) -> Dict[str, Any]:
    q = f'''
        SELECT
            count(*) AS total,
            count("{column}") AS non_null,
            count(DISTINCT "{column}") AS distinct_vals,
            sum(CASE WHEN trim(coalesce("{column}", '')) IN {SENTINELS} THEN 1 ELSE 0 END) AS sentinel_count,
            min(length("{column}")) AS min_len,
            max(length("{column}")) AS max_len,
            avg(length("{column}")) AS avg_len
        FROM {table}
    '''
    total, non_null, distinct, sentinels, min_len, max_len, avg_len = con.execute(q).fetchone()

    top = con.execute(f'''
        SELECT "{column}" AS v, count(*) AS n FROM {table}
        WHERE "{column}" IS NOT NULL GROUP BY 1 ORDER BY n DESC, v LIMIT {top_k}
    ''').fetchall()

    patterns = con.execute(f'''
        SELECT p, count(*) AS n FROM (
            SELECT substr(regexp_replace(regexp_replace(
                "{column}", '[0-9]', '9', 'g'), '[A-Za-z]', 'A', 'g'), 1, 40) AS p
            FROM {table} WHERE "{column}" IS NOT NULL
        ) GROUP BY 1 ORDER BY n DESC, p LIMIT 8
    ''').fetchall()

    return {
        "column": column,
        "total_rows": total,
        "null_count": total - non_null,
        "null_pct": round(100.0 * (total - non_null) / total, 2) if total else 0.0,
        "sentinel_count": sentinels,
        "distinct_count": distinct,
        "cardinality_ratio": round(distinct / non_null, 4) if non_null else 0.0,
        "length": {"min": min_len, "max": max_len, "avg": round(avg_len or 0, 1)},
        "top_values": [{"value": v, "count": n} for v, n in top],
        "shape_patterns": [{"pattern": p, "count": n} for p, n in patterns],
    }


def profile_table(con, table: str, exclude_prefix: str = "_") -> Dict[str, Any]:
    schema, name = table.split(".")
    cols = [
        r[0]
        for r in con.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema=? AND table_name=? ORDER BY ordinal_position",
            [schema, name],
        ).fetchall()
        if not r[0].startswith(exclude_prefix)
    ]
    rows = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    return {
        "table": table,
        "row_count": rows,
        "columns": [profile_column(con, table, c) for c in cols],
    }


def distinct_values(con, table: str, column: str, min_count: int = 1) -> List[Dict[str, Any]]:
    rows = con.execute(f'''
        SELECT trim("{column}") AS v, count(*) AS n FROM {table}
        WHERE "{column}" IS NOT NULL AND trim("{column}") <> ''
        GROUP BY 1 HAVING count(*) >= {min_count} ORDER BY n DESC, v
    ''').fetchall()
    return [{"value": v, "count": n} for v, n in rows]


def compact(profile: Dict[str, Any], max_chars: int = 12000) -> str:
    text = json.dumps(profile, indent=1)
    if len(text) <= max_chars:
        return text
    trimmed = dict(profile)
    for col in trimmed.get("columns", []):
        col["top_values"] = col["top_values"][:8]
        col["shape_patterns"] = col["shape_patterns"][:4]
    return json.dumps(trimmed, indent=1)[:max_chars]
