#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "sqlglot[rs]>=26.0.0",
# ]
# ///
"""
Discover candidate dbt models from a corpus of ad-hoc SQL files.

Analyzes a folder (or list) of .sql files, aggregates which tables are
repeatedly joined together, and surfaces self-evident grouping candidates
for a dbt engineer/analyst to consider turning into dbt models.

This script emits RAW STRUCTURAL SIGNALS only. It does not name models,
assign layers (staging/intermediate/mart), or generate {{ ref() }} stubs.
That judgment is the agent/analyst's job.

Usage:
    uv run corpus_analysis.py ./queries --format json
    uv run corpus_analysis.py @q1.sql @q2.sql --dialect snowflake
    uv run corpus_analysis.py ./queries --min-co-join 3 --format markdown
"""

import argparse
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

# Reuse the tested per-query analyzer from analyze_query.py (kebab-case dir,
# so we resolve by absolute path rather than a package import).
_SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.append(str(_SCRIPT_DIR))
from analyze_query import analyze_query  # noqa: E402


def read_input(value: str) -> str:
    if value.startswith("@"):
        try:
            with open(value[1:], "r", encoding="utf-8") as f:
                return f.read()
        except FileNotFoundError:
            sys.exit(f"Error: File not found: {value[1:]}")
        except Exception as e:
            sys.exit(f"Error reading file {value[1:]}: {e}")
    return value


def parse_schema(schema_str: str | None) -> dict | None:
    if not schema_str:
        return None
    content = read_input(schema_str)
    try:
        return json.loads(content)
    except json.JSONDecodeError as e:
        sys.exit(f"Error: Invalid JSON schema: {e}")


def resolve_files(inputs: list[str]) -> list[Path]:
    """Resolve CLI inputs to a flat list of .sql file paths.

    Accepts directories (globbed recursively for *.sql), @file.sql refs,
    and bare file paths. Returns paths sorted for deterministic output.
    """
    paths: list[Path] = []
    for raw in inputs:
        p = Path(raw[1:]) if raw.startswith("@") else Path(raw)
        if p.is_dir():
            paths.extend(sorted(p.rglob("*.sql")))
        elif p.is_file():
            paths.append(p)
        else:
            sys.exit(f"Error: Not a file or directory: {raw}")
    # Dedupe while preserving order, then sort for determinism.
    seen = set()
    unique = [p for p in paths if not (p in seen or seen.add(p))]
    return sorted(unique)


def build_alias_to_table(tables: list[dict]) -> dict[str, str]:
    """Map alias -> base table name. Also map base name -> itself."""
    m: dict[str, str] = {}
    for t in tables:
        name = t["name"]
        m[name] = name
        if t.get("alias"):
            m[t["alias"]] = name
    return m


def normalize_join_key(condition: str, alias_map: dict[str, str], dialect: str | None) -> str | None:
    """Normalize a join condition like 'o.user_id = u.id' to a canonical
    'orders.user_id = users.id' form (sides sorted), so the same join
    expressed with different aliases is recognized as identical."""
    if not condition:
        return None
    try:
        expr = sqlglot.parse_one(condition, dialect=dialect, into=exp.Condition)
    except SqlglotError:
        return None
    sides = []
    for col in expr.find_all(exp.Column):
        tbl = col.table or "unknown"
        base = alias_map.get(tbl, tbl)
        sides.append(f"{base}.{col.name}")
    if len(sides) < 2:
        return None
    # Use the first two column references (a join condition is typically a=b).
    pair = sorted(sides[:2])
    return f"{pair[0]} = {pair[1]}"


def extract_filter_columns(sql: str, dialect: str | None, alias_map: dict[str, str]) -> list[tuple[str, str]]:
    """Walk the WHERE clause and return [(base_table, column), ...].

    Done with a separate lightweight parse so we don't modify analyze_query.
    Returns an empty list if there's no WHERE or it can't be parsed.
    """
    try:
        ast = sqlglot.parse_one(sql, dialect=dialect)
    except SqlglotError:
        return []
    where = ast.find(exp.Where) if ast else None
    if not where:
        return []
    out = []
    for col in where.find_all(exp.Column):
        tbl = col.table or "unknown"
        base = alias_map.get(tbl, tbl)
        out.append((base, col.name))
    return out


def analyze_corpus(
    files: list[Path],
    dialect: str | None,
    schema: dict | None,
    min_co_join: int,
) -> dict:
    per_file: list[dict] = []
    skipped: list[dict] = []

    for path in files:
        try:
            sql = path.read_text(encoding="utf-8")
        except Exception as e:
            skipped.append({"file": str(path), "error": f"read error: {e}"})
            continue
        result = analyze_query(sql, dialect=dialect, schema=schema)
        if not result.get("success"):
            skipped.append({"file": str(path), "error": result.get("error", "unknown")})
            continue
        per_file.append({"file": path.name, "path": str(path), "analysis": result, "sql": sql})

    # ---- Aggregation ----
    # co_joins: frozenset(table_names) -> {count, files, conditions: Counter, keys: Counter}
    co_joins: dict[frozenset, dict] = defaultdict(
        lambda: {"count": 0, "files": [], "conditions": Counter(), "keys": Counter()}
    )
    # table_usage: table -> {files: set, selected: Counter, filtered: Counter, aggregated: Counter}
    table_usage: dict[str, dict] = defaultdict(
        lambda: {
            "files": set(),
            "selected": Counter(),
            "filtered": Counter(),
            "aggregated": Counter(),
        }
    )

    for entry in per_file:
        a = entry["analysis"]
        tables = a.get("tables", [])
        cte_names = {c["name"] for c in a.get("ctes", [])}
        # Base tables = real source tables, excluding CTEs defined in this query.
        base_table_set = {t["name"] for t in tables if t["name"] not in cte_names}
        # alias_map includes CTEs so we can resolve them, but we only record
        # usage for base tables below.
        alias_map = build_alias_to_table(tables)
        table_names = sorted(base_table_set)
        fname = entry["file"]

        # Per-table column hints (selected / aggregated) from column sources.
        for col in a.get("columns", []):
            is_agg = col.get("transformation") == "aggregated" or "aggregation" in col
            for src in col.get("sources", []):
                tbl_alias = src.get("table", "unknown")
                base = alias_map.get(tbl_alias, tbl_alias)
                if base not in base_table_set:
                    continue
                table_usage[base]["selected"][src["column"]] += 1
                if is_agg:
                    table_usage[base]["aggregated"][src["column"]] += 1

        # Filter columns (separate lightweight parse).
        for base, col_name in extract_filter_columns(entry["sql"], dialect, alias_map):
            if base not in base_table_set:
                continue
            table_usage[base]["filtered"][col_name] += 1

        for base in table_names:
            table_usage[base]["files"].add(fname)

        # Co-join group: only sets of 2+ tables represent a real co-join.
        if len(table_names) >= 2:
            key = frozenset(table_names)
            grp = co_joins[key]
            grp["count"] += 1
            grp["files"].append(fname)
            for j in a.get("joins", []):
                cond = j.get("condition")
                if not cond:
                    continue
                grp["conditions"][cond] += 1
                nkey = normalize_join_key(cond, alias_map, dialect)
                if nkey:
                    grp["keys"][nkey] += 1

    # ---- Build candidates ----
    candidates = []
    cid = 0
    # Sort by count desc, then by table set for determinism.
    ranked = sorted(co_joins.items(), key=lambda kv: (-kv[1]["count"], sorted(kv[0])))
    for table_set, info in ranked:
        if info["count"] < min_co_join:
            continue
        cid += 1
        tables_sorted = sorted(table_set)

        # Join conditions ranked by occurrence.
        join_conditions = [
            {"condition": c, "occurrences": n}
            for c, n in info["conditions"].most_common()
        ]
        # Stable keys = keys present in every occurrence of the group.
        stable_keys = [k for k, n in info["keys"].items() if n >= info["count"]]

        # Per-table column hints for tables in this candidate.
        hints = {}
        for t in tables_sorted:
            if t not in table_usage:
                continue
            tu = table_usage[t]
            hints[t] = {
                "files": len(tu["files"]),
                "selected": [{"column": c, "count": n} for c, n in tu["selected"].most_common()],
                "filtered": [{"column": c, "count": n} for c, n in tu["filtered"].most_common()],
                "aggregated": [{"column": c, "count": n} for c, n in tu["aggregated"].most_common()],
            }

        candidates.append({
            "candidate_id": f"c{cid}",
            "tables": tables_sorted,
            "co_join_count": info["count"],
            "consolidates_files": sorted(set(info["files"])),
            "join_conditions": join_conditions,
            "join_key_stability": {
                "stable_keys": stable_keys,
                "total_distinct_keys": len(info["keys"]),
            },
            "table_column_hints": hints,
        })

    # ---- Hot columns (all tables, not just candidates) ----
    hot_columns = {}
    for t, tu in table_usage.items():
        hot_columns[t] = {
            "selected": [c for c, _ in tu["selected"].most_common(5)],
            "filtered": [c for c, _ in tu["filtered"].most_common(5)],
            "aggregated": [c for c, _ in tu["aggregated"].most_common(5)],
        }

    return {
        "success": True,
        "dialect": dialect,
        "files_analyzed": len(per_file),
        "files_skipped": len(skipped),
        "skipped_files": skipped,
        "candidates": candidates,
        "hot_columns": hot_columns,
    }


def format_as_markdown(result: dict) -> str:
    lines = ["# dbt Model Discovery", ""]
    lines.append(
        f"Analyzed **{result['files_analyzed']}** file(s); "
        f"skipped **{result['files_skipped']}**."
    )
    lines.append("")

    if result["skipped_files"]:
        lines.append("## Skipped Files")
        for s in result["skipped_files"]:
            lines.append(f"- `{s['file']}`: {s['error']}")
        lines.append("")

    cands = result["candidates"]
    if not cands:
        lines.append("## No strong model candidates found")
        lines.append(
            "No table group was joined together often enough to surface a "
            "self-evident candidate. Either the corpus is sporadic, or the "
            "repeated joins are below the configured threshold "
            "(try lowering `--min-co-join`)."
        )
        return "\n".join(lines)

    lines.append(f"## Candidates ({len(cands)})")
    lines.append("")
    for c in cands:
        lines.append(f"### {c['candidate_id']}: {', '.join(c['tables'])}")
        lines.append(f"- **Co-join count**: {c['co_join_count']}")
        lines.append(f"- **Consolidates**: {', '.join(c['consolidates_files'])}")
        if c["join_key_stability"]["stable_keys"]:
            lines.append(
                "- **Stable join keys**: "
                + "; ".join(c["join_key_stability"]["stable_keys"])
            )
        lines.append("- **Join conditions**:")
        for jc in c["join_conditions"]:
            lines.append(f"  - `{jc['condition']}` (x{jc['occurrences']})")
        lines.append("- **Per-table column hints**:")
        for tbl, hints in c["table_column_hints"].items():
            sel = ", ".join(h["column"] for h in hints["selected"]) or "-"
            flt = ", ".join(h["column"] for h in hints["filtered"]) or "-"
            agg = ", ".join(h["column"] for h in hints["aggregated"]) or "-"
            lines.append(f"  - `{tbl}`: selected=[{sel}] filtered=[{flt}] aggregated=[{agg}]")
        lines.append("")

    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(
        description="Discover candidate dbt models from a corpus of SQL files."
    )
    parser.add_argument(
        "inputs",
        nargs="+",
        help="Directory of .sql files, or @file.sql references, or file paths.",
    )
    parser.add_argument("--dialect", "-d", default="redshift")
    parser.add_argument("--schema", "-s", default=None, help="JSON schema string or @filepath")
    parser.add_argument(
        "--min-co-join",
        type=int,
        default=2,
        help="Minimum co-occurrence to flag a candidate (default: 2).",
    )
    parser.add_argument("--format", "-f", choices=["json", "markdown"], default="json")

    args = parser.parse_args()
    schema = parse_schema(args.schema)
    files = resolve_files(args.inputs)

    if not files:
        result = {
            "success": True,
            "dialect": args.dialect,
            "files_analyzed": 0,
            "files_skipped": 0,
            "skipped_files": [],
            "candidates": [],
            "hot_columns": {},
        }
    else:
        result = analyze_corpus(files, args.dialect, schema, args.min_co_join)

    if args.format == "markdown":
        print(format_as_markdown(result))
    else:
        print(json.dumps(result, indent=2))

    sys.exit(0 if result.get("success") else 1)


if __name__ == "__main__":
    main()
