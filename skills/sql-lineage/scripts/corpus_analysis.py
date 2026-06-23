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
from analyze_query import analyze_query, analyze_select  # noqa: E402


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
    """Map alias -> base table name. Also map base name -> itself.

    Known limitation: this is a flat (non-scope-aware) map. If the same alias
    is bound to different physical tables in different scopes within one file
    (e.g. a CTE and the outer query both alias their first table as `o`), the
    last binding wins and filter columns may be misattributed. Scope-aware
    resolution is deferred to v2; rare in practice for ad-hoc analytical SQL.
    """
    m: dict[str, str] = {}
    for t in tables:
        name = t["name"]
        m[name] = name
        if t.get("alias"):
            m[t["alias"]] = name
    return m


def normalize_join_key(condition: str, alias_map: dict[str, str], dialect: str | None) -> list[str]:
    """Normalize a join condition to canonical 'table.col = table.col' pairs
    (sides sorted within each pair).

    Handles compound conditions joined by AND, e.g.
        'o.id = oi.order_id AND o.tenant_id = oi.tenant_id'
    returns both pairs. Each pair's sides are sorted alphabetically so the
    same join expressed with different aliases is recognized as identical.

    Returns a list of normalized pair strings (possibly empty on failure).
    """
    if not condition:
        return []
    try:
        expr = sqlglot.parse_one(condition, dialect=dialect, into=exp.Condition)
    except SqlglotError:
        return []

    # Split compound conditions on AND into individual equalities.
    equalities = list(expr.find_all(exp.EQ))
    if not equalities:
        return []

    pairs: list[str] = []
    for eq in equalities:
        sides = []
        for col in eq.find_all(exp.Column):
            tbl = col.table or "unknown"
            base = alias_map.get(tbl, tbl)
            sides.append(f"{base}.{col.name}")
        if len(sides) >= 2:
            # Use the first two column references of this equality.
            pair = sorted(sides[:2])
            pairs.append(f"{pair[0]} = {pair[1]}")
    return pairs


def extract_filter_columns(sql: str, dialect: str | None, alias_map: dict[str, str]) -> list[tuple[str, str]]:
    """Walk ALL WHERE clauses in the query (root + CTEs + subqueries) and
    return [(base_table, column), ...].

    Uses find_all(exp.Where) so filters nested inside CTEs are counted too,
    keeping filter scope consistent with the selected/aggregated hints (which
    are derived from the full AST). Done with a separate lightweight parse so
    we don't modify analyze_query.

    Caveat: alias resolution uses the flat alias_map from build_alias_to_table,
    which is not scope-aware. If the same alias letter maps to different tables
    across scopes in one file, filter columns may be misattributed. See that
    function's docstring.

    Returns an empty list if there is no WHERE or the SQL can't be parsed.
    """
    try:
        ast = sqlglot.parse_one(sql, dialect=dialect)
    except SqlglotError:
        return []
    if not ast:
        return []
    out = []
    for where in ast.find_all(exp.Where):
        for col in where.find_all(exp.Column):
            tbl = col.table or "unknown"
            base = alias_map.get(tbl, tbl)
            out.append((base, col.name))
    return out


def cte_fingerprint(
    cte_body: exp.Expression,
    file_cte_names: set[str],
    dialect: str | None,
) -> dict | None:
    """Compute a structural fingerprint for a CTE body.

    The fingerprint captures the "shape" of the CTE — which base tables it
    reads from, which join keys connect them, and the distribution of column
    transformation types. Two CTEs with the same fingerprint are structurally
    identical (same join work, same transformation pattern) and are candidates
    for consolidation into a shared dbt intermediate model.

    Column names and expressions are deliberately NOT part of the fingerprint
    — two CTEs joining the same tables on the same keys but selecting different
    columns are still consolidation candidates.

    Returns None if the CTE body cannot be analyzed.
    """
    try:
        r = analyze_select(cte_body, dialect, None)
    except Exception:
        return None

    tables = r.get("tables", [])
    # Exclude CTE names defined in the same file (they're not base tables).
    base_tables = sorted({t["name"] for t in tables if t["name"] not in file_cte_names})
    alias_map = build_alias_to_table(tables)

    # Normalized join keys within the CTE body.
    join_keys: set[str] = set()
    for j in r.get("joins", []):
        cond = j.get("condition")
        if cond:
            for k in normalize_join_key(cond, alias_map, dialect):
                join_keys.add(k)

    # Transformation shape: count of passthrough/renamed/aggregated/derived/window.
    shape: dict[str, int] = {}
    for c in r.get("columns", []):
        t = c.get("transformation", "unknown")
        shape[t] = shape.get(t, 0) + 1
    shape["window"] = len(r.get("window_functions", []))

    return {
        "base_tables": base_tables,
        "join_keys": sorted(join_keys),
        "shape": shape,
    }


def fingerprint_hash(fp: dict) -> str:
    """Stable hash for grouping identical fingerprints."""
    return json.dumps(fp, sort_keys=True)


def analyze_corpus(
    files: list[Path],
    dialect: str | None,
    schema: dict | None,
    min_co_join: int,
    max_candidates: int = 10,
) -> dict:
    per_file: list[dict] = []
    skipped: list[dict] = []
    # Collect CTE entries for repeated-CTE detection: {file, cte_name, fingerprint, fingerprint_hash}
    all_ctes: list[dict] = []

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
        lambda: {
            "count": 0,
            "files": [],
            "conditions": Counter(),
            "keys": Counter(),
        }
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

        # Collect CTE fingerprints for repeated-CTE detection.
        try:
            file_ast = sqlglot.parse_one(entry["sql"], dialect=dialect)
            for cte in file_ast.find_all(exp.CTE):
                fp = cte_fingerprint(cte.this, cte_names, dialect)
                if fp:
                    all_ctes.append({
                        "file": fname,
                        "cte_name": cte.alias,
                        "fingerprint": fp,
                        "fingerprint_hash": fingerprint_hash(fp),
                    })
        except SqlglotError:
            pass  # Per-CTE failures are non-fatal; the file already analyzed OK.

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
                for nkey in normalize_join_key(cond, alias_map, dialect):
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
        total = info["count"]

        # Join conditions ranked by occurrence, each annotated with its
        # normalized form(s) so markdown can show the clean version.
        join_conditions = []
        for c, n in info["conditions"].most_common():
            nkeys = normalize_join_key(c, {}, dialect) if c else []
            join_conditions.append({
                "condition": c,
                "normalized": nkeys,
                "occurrences": n,
            })

        # Rich key stability: per-key occurrences + stable flag.
        # Sorted by occurrences desc, then key asc for determinism.
        key_entries = [
            {
                "key": k,
                "occurrences": n,
                "stable": n >= total,
            }
            for k, n in sorted(info["keys"].items(), key=lambda kv: (-kv[1], kv[0]))
        ]
        stable_keys = [e["key"] for e in key_entries if e["stable"]]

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
                "keys": key_entries,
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

    # ---- Apply --max-candidates cap (0 means 0; no unlimited sentinel) ----
    total_candidates = len(candidates)
    truncated = False
    if max_candidates >= 0 and total_candidates > max_candidates:
        candidates = candidates[:max_candidates]
        truncated = True

    # ---- Repeated CTE detection (structural fingerprint clustering) ----
    # Group CTEs by fingerprint hash; emit groups spanning >= `min_co_join`
    # distinct files. NOTE: --min-co-join is intentionally reused here as the
    # repeated-CTE threshold (a design decision, not an accident). Raising it
    # suppresses both co-join candidates and repeated-CTE groups. If you need
    # independent control, add a separate --min-cte-repeat flag (deferred v2).
    fp_groups: dict[str, list[dict]] = defaultdict(list)
    for entry in all_ctes:
        fp_groups[entry["fingerprint_hash"]].append(entry)

    repeated_ctes: list[dict] = []
    rid = 0
    # Sort by group size desc, then by hash for determinism.
    for h, members in sorted(fp_groups.items(), key=lambda kv: (-len(kv[1]), kv[0])):
        distinct_files = sorted({m["file"] for m in members})
        if len(distinct_files) < min_co_join:
            continue
        rid += 1
        fp = members[0]["fingerprint"]
        repeated_ctes.append({
            "repeated_cte_id": f"r{rid}",
            "count": len(members),
            "distinct_files": len(distinct_files),
            "ctes": [
                {"file": m["file"], "cte_name": m["cte_name"]}
                for m in sorted(members, key=lambda m: (m["file"], m["cte_name"]))
            ],
            "fingerprint": fp,
            "shared_base_tables": fp["base_tables"],
            "note": (
                "These CTEs share the same structural fingerprint (same source "
                "tables, join keys, and column-transformation shape). Consider "
                "consolidating into a single shared intermediate model."
            ),
        })

    return {
        "success": True,
        "dialect": dialect,
        "files_analyzed": len(per_file),
        "files_skipped": len(skipped),
        "skipped_files": skipped,
        "candidates": candidates,
        "candidate_summary": {
            "total": total_candidates,
            "shown": len(candidates),
            "truncated": truncated,
            "max_candidates": max_candidates,
        },
        "repeated_ctes": repeated_ctes,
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
        lines.append("")
    else:
        summary = result.get("candidate_summary", {})
        if summary.get("truncated"):
            lines.append(
                f"> Showing top {summary['shown']} of {summary['total']} candidates. "
                f"Raise `--max-candidates` to see more."
            )
            lines.append("")

        lines.append(f"## Candidates (showing {len(cands)} of {summary.get('total', len(cands))})")
        lines.append("")
        for c in cands:
            lines.append(f"### {c['candidate_id']}: {', '.join(c['tables'])}")
            lines.append(f"- **Co-join count**: {c['co_join_count']}")
            lines.append(f"- **Consolidates**: {', '.join(c['consolidates_files'])}")

            # Join key stability: show stable keys prominently, then near-stable.
            stability = c["join_key_stability"]
            stable = [e for e in stability["keys"] if e["stable"]]
            unstable = [e for e in stability["keys"] if not e["stable"]]
            if stable:
                lines.append(
                    "- **Stable join keys** (present in every occurrence): "
                    + "; ".join(f"`{e['key']}`" for e in stable)
                )
            if unstable:
                lines.append("- **Other join keys**:")
                for e in unstable:
                    lines.append(
                        f"  - `{e['key']}` (x{e['occurrences']} of {c['co_join_count']})"
                    )

            lines.append("- **Join conditions** (normalized):")
            for jc in c["join_conditions"]:
                norm = ", ".join(jc["normalized"]) or jc["condition"]
                lines.append(f"  - `{norm}` (x{jc['occurrences']})")
            lines.append("- **Per-table column hints**:")
            for tbl, hints in c["table_column_hints"].items():
                sel = ", ".join(h["column"] for h in hints["selected"]) or "-"
                flt = ", ".join(h["column"] for h in hints["filtered"]) or "-"
                agg = ", ".join(h["column"] for h in hints["aggregated"]) or "-"
                lines.append(f"  - `{tbl}`: selected=[{sel}] filtered=[{flt}] aggregated=[{agg}]")
            lines.append("")

    # ---- Repeated CTE shapes ----
    repeated = result.get("repeated_ctes", [])
    if repeated:
        lines.append(f"## Repeated CTE Shapes ({len(repeated)})")
        lines.append("")
        for r in repeated:
            lines.append(f"### {r['repeated_cte_id']}: {r['count']} CTE(s) across {r['distinct_files']} file(s)")
            cte_list = ", ".join(f"`{m['file']}::{m['cte_name']}`" for m in r["ctes"])
            lines.append(f"- **CTEs**: {cte_list}")
            lines.append(f"- **Shared base tables**: {', '.join(r['shared_base_tables']) or '(none)'}")
            fp = r["fingerprint"]
            shape_str = ", ".join(f"{k}: {v}" for k, v in sorted(fp["shape"].items()))
            lines.append(f"- **Transformation shape**: {shape_str}")
            if fp["join_keys"]:
                lines.append(f"- **Join keys**: {'; '.join(fp['join_keys'])}")
            lines.append(f"- {r['note']}")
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
    parser.add_argument(
        "--max-candidates",
        type=int,
        default=10,
        help="Maximum number of candidates to return (default: 10; 0 returns none).",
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
            "candidate_summary": {
                "total": 0,
                "shown": 0,
                "truncated": False,
                "max_candidates": args.max_candidates,
            },
            "repeated_ctes": [],
            "hot_columns": {},
        }
    else:
        result = analyze_corpus(
            files, args.dialect, schema, args.min_co_join, args.max_candidates
        )

    if args.format == "markdown":
        print(format_as_markdown(result))
    else:
        print(json.dumps(result, indent=2))

    sys.exit(0 if result.get("success") else 1)


if __name__ == "__main__":
    main()
