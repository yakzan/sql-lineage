---
name: sql-lineage-analyzer
description: |
  Deterministic SQL query analysis using sqlglot AST parsing. Use this skill when:
  - Tracing where a column/field originates from in complex queries
  - Understanding how columns are transformed through CTEs, subqueries, or joins
  - Finding column definitions in CTEs (even if not in final output)
  - Debugging SQL queries to find field sources
  - Analyzing query structure and column dependencies
  - Extracting table and column metadata from SQL
  - Discovering candidate dbt models from a corpus of ad-hoc SQL files
  Never guess about column origins - always use these tools for certainty.
model: claude-sonnet-4-20250514
allowed-tools: Read, Bash, Grep, Glob
---

# SQL Lineage Analyzer

This skill provides deterministic SQL analysis using sqlglot's Abstract Syntax Tree (AST)
parsing. Unlike probabilistic approaches, AST-based analysis gives you certainty about
column origins and transformations.

## Key Features

- **Default dialect: Redshift** - No need to specify dialect for Redshift queries
- **CTE-aware column tracing** - Finds columns in CTEs even if not in final SELECT
- **Recursive CTE tracing** - Automatically traces through multiple CTE levels to source tables
- **Self-referencing resolution** - Resolves columns that reference earlier aliases in the same SELECT
- **Impact analysis** - Reverse lineage: find all columns affected by changing a source column
- **Alias/base table matching** - Accepts both table aliases and base table names for impact queries
- **UNION branch awareness** - Keeps per-branch lineage (e.g., `orders.status` vs `archived_orders.status`)
- **Inline subquery traversal** - Treats inline subqueries like anonymous CTEs for impact
- **Graph export** - Emit node/edge graphs for agent use (`--include-graph` or `-f graph`)
- **Diff impact** - Compare two SQL versions and report added/removed/changed dependencies
- **Agent-friendly modes** - `--summary-only` and `--include-line-numbers` for lightweight output with navigation hints
- **Data type inference** - Infers output data types (COUNT→BIGINT, SUM→NUMERIC, etc.)
- **Aggregation semantics** - Tracks aggregation functions and GROUP BY context
- **Expression truncation** - Use `--max-expr-length N` to limit output size for complex queries
- **Depth limiting** - Use `--depth N` to limit recursive tracing depth
- **CTE dependency diagrams** - Generate Mermaid flowcharts of CTE dependencies
- **UNION branch tracking** - Identifies which UNION branch a column comes from
- **Never fails silently** - Always returns useful context about what was found

## Quick Reference

### Trace a specific column's lineage
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py \
  "SELECT user_id, total FROM (SELECT id as user_id, amount as total FROM orders) t" \
  --column user_id
```

### Trace a column in a CTE (new!)
```bash
# Even if total_amount is only in a CTE (not final output), this works:
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py \
  @query.sql --column total_amount --format tree
```

### Analyze all columns in a query
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/analyze_query.py \
  "SELECT a.id, b.name FROM users a JOIN profiles b ON a.id = b.user_id"
```

### With schema for disambiguation
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py \
  "SELECT * FROM x JOIN y ON x.id = y.id" \
  --column name \
  --schema '{"x": {"id": "INT", "name": "VARCHAR"}, "y": {"id": "INT", "email": "VARCHAR"}}'
```

### List all CTEs in a query
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/list_ctes.py @query.sql
```

### Generate CTE dependency diagram (Mermaid)
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/analyze_query.py @query.sql --format diagram
```

### Get concise summary of query structure
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/analyze_query.py @query.sql --format summary
```

### Trace with expression truncation (for huge queries)
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py \
  @query.sql --column qis --max-expr-length 200 --format tree
```

### Limit recursion depth
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py \
  @query.sql --column total --depth 2
```

### Impact analysis (reverse lineage)
```bash
# What columns are affected if orders.status changes?
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/impact_analysis.py \
  @query.sql --source-column orders.status --format tree

# For large queries: use summary-only + line-numbers for lightweight output
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/impact_analysis.py \
  @query.sql --source-column status --summary-only --include-line-numbers
```
The `--summary-only` flag omits expressions (56% size reduction), while `--include-line-numbers` adds CTE line locations for targeted file reading.

#### Impact graph (machine-parseable)
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/impact_analysis.py \
  @query.sql --source-column status --format graph
```

#### Impact diff between two SQL versions
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/impact_analysis.py \
  --diff-old @baseline.sql --diff-new @candidate.sql --source-column status --format json
```
> Diff mode uses full expressions (no `--summary-only` / `--max-expr-length`) and supports `json` or `graph` output.

### Specify SQL dialect (if not Redshift)
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/analyze_query.py \
  "SELECT PARSE_DATE('%Y%m%d', date_str) FROM events" \
  --dialect bigquery
```

## Supported Dialects

Use the `--dialect` flag with one of:
- `redshift` - Amazon Redshift **(default)**
- `bigquery` - Google BigQuery
- `snowflake` - Snowflake
- `postgres` - PostgreSQL
- `mysql` - MySQL
- `spark` - Apache Spark SQL
- `databricks` - Databricks SQL
- `duckdb` - DuckDB
- `trino` / `presto` - Trino/Presto
- `hive` - Apache Hive
- `sqlite` - SQLite
- `tsql` - T-SQL (SQL Server)
- `oracle` - Oracle

## trace_column.py Output Types

The trace script returns one of three result types:

### 1. Column in final output
Full lineage tree with nodes and edges for visualization.

### 2. Column in CTE(s)
```json
{
  "success": true,
  "column": "total_amount",
  "in_final_output": false,
  "found_in": [
    {
      "location": "cte",
      "cte_name": "monthly_totals",
      "expression": "sum(...) / sum(expected_value)",
      "sources": ["daily_totals.actual_value", "daily_totals.expected_value"]
    }
  ],
  "available_ctes": ["daily_totals", "monthly_totals", "weekly_totals"]
}
```

**Tracing through multiple CTEs:** If a source (e.g., `daily_totals.actual_value`) references another CTE in `available_ctes`, call `trace_column.py` again with that column to trace further back to source tables.

### 3. Column not found
```json
{
  "success": false,
  "column": "unknown_col",
  "error": "Column 'unknown_col' not found in query",
  "available_in_output": ["id", "status"],
  "available_ctes": ["monthly_totals", "weekly_totals", "base"],
  "hint": "Check spelling. Use analyze_query.py to see all CTEs and their columns."
}
```

## When to Use Schema Information

Schema is required when:
1. Query uses `SELECT *` - need to know which columns exist
2. Columns are referenced without table prefix in JOINs
3. Column could come from multiple tables (ambiguous reference)

Schema format (JSON):
```json
{
  "table_name": {
    "column1": "TYPE",
    "column2": "TYPE"
  }
}
```

## Understanding Output

### Lineage Node Types
- **table**: Column comes directly from a source table
- **derived**: Column is computed/transformed from other columns
- **subquery**: Column comes from a subquery or CTE

### Transformation Types
- **passthrough**: Column passes through unchanged (e.g., `SELECT id FROM t`)
- **renamed**: Column is aliased (e.g., `SELECT id AS user_id`)
- **derived**: Column is computed (e.g., `SELECT a + b AS total`)
- **aggregated**: Column uses aggregation (e.g., `SELECT SUM(amount)`)

## Tracing Through Multiple CTE Levels

When a column is defined in a CTE that references another CTE, you can trace the full lineage by making multiple calls:

```bash
# Step 1: Find where `final_metric` is defined
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py @query.sql --column final_metric
# Returns: found_in cte3, sources: ["cte2.intermediate"], available_ctes: ["cte1", "cte2", "cte3"]

# Step 2: "cte2" is in available_ctes, so trace the source column
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py @query.sql --column intermediate
# Returns: found_in cte2, sources: ["cte1.base_value"], available_ctes: [...]

# Step 3: Continue until sources point to actual tables (not CTEs)
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py @query.sql --column base_value
# Returns: found_in cte1, sources: ["orders.amount"] - done! orders is a table
```

This agent-driven approach keeps the tool simple while allowing full traceability.

## dbt Layer Discovery (Multi-Query)

Use this workflow when an analyst or dbt engineer has a folder of ad-hoc `.sql`
files and wants to know which tables are repeatedly joined together — i.e.
candidates worth consolidating into dbt models.

### Run the corpus analysis
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/corpus_analysis.py \
  ./queries --format json
```

The script emits **raw structural signals only**. It does NOT name models,
assign layers (staging/intermediate/mart), or generate `{{ ref() }}` stubs.
That judgment is yours.

Options:
- `--dialect, -d` — SQL dialect (default: redshift)
- `--schema, -s` — JSON schema string or `@filepath` (shared across all files)
- `--min-co-join N` — minimum co-occurrence to flag a candidate (default: 2)
- `--max-candidates N` — maximum candidates to return (default: 10; 0 returns none)
- `--format, -f` — `json` (default) or `markdown`

### What you get
- `candidates[]` — table groups joined together in multiple files, with:
  - `co_join_count` and `consolidates_files`
  - `join_conditions` ranked by occurrence, each with a normalized form
  - `join_key_stability.keys` — per key: `{key, occurrences, stable}` where
    `stable` means present in *every* occurrence. Near-stable keys (present in
    some but not all files) are reported with their occurrence count so you can
    judge how strong the signal is.
  - `table_column_hints` — per-table columns that are selected / filtered /
    aggregated (filters include WHERE clauses at all scopes: root + CTEs +
    subqueries)
- `candidate_summary` — `{total, shown, truncated, max_candidates}`
- `repeated_ctes[]` — CTEs that share the same structural fingerprint across
  ≥2 distinct files (same base tables, join keys, and column-transformation
  shape). Each entry lists the matching CTEs by file+name, the shared base
  tables, the transformation shape, and a consolidation note. These are the
  "same join work rebuilt in multiple places" pattern — the #1 real-world dbt
  pain. Column names and expressions are deliberately NOT part of the
  fingerprint; two CTEs doing the same join work but selecting different
  columns are still consolidation candidates.
- `hot_columns` — top selected/filtered/aggregated columns per table across the
  whole corpus
- `skipped_files[]` — files that failed to parse (run never aborts on one bad
  file)

### Agent workflow
1. Run `corpus_analysis.py` on the directory.
2. Review `candidates[]`. **Only surface candidates you judge self-evident.**
   If the signal is weak or the corpus is sporadic, say "no strong model
   candidates found" and explain why — an empty result is valid and honest.
3. For each candidate you surface, propose **in chat** (never write files):
   - A suggested model name (snake_case)
   - The tables it groups, with the stable join keys
   - Which ad-hoc files it consolidates
   - A `SELECT ... FROM {{ ref('...') }} JOIN {{ ref('...') }} ON ...` stub
   - A one-line rationale
4. Review `repeated_ctes[]`. For each group, propose **in chat**:
   - A shared intermediate model name (snake_case)
   - The base tables and join keys it consolidates
   - Which files/CTEs it replaces
   - A `{{ ref() }}`-based stub using the shared join keys
   - A note that column selection should be unioned/merged by the analyst
5. Offer to draft `schema.yml` test entries (`not_null` / `unique` on the join
   grain) on request.

### Caveats
- Candidates are **structural** suggestions based on repeated joins. Business
  semantics, grain, and layer assignment require analyst confirmation.
- Column hints are per-source-table frequency only. Computed/derived columns
  are **not** reconciled across files — expressions like `revenue_after_discount`
  in one file will not be matched against `net_revenue` in another.
- CTEs and subquery aliases are excluded from candidates; only base source
  tables are considered for co-join grouping.
- Self-referential joins (e.g. `users u1 JOIN users u2 ON u1.id = u2.manager_id`)
  are **not surfaced** as candidates in v1 — they collapse to a single-table set
  with no co-join group.
- Compound join keys (`ON a.id = b.id AND a.tenant = b.tenant`) are split into
  separate normalized pairs, each tracked independently for stability.
- `candidates: []` is a valid result when the corpus is sporadic.

## For Complex Analysis

For detailed reference on sqlglot's capabilities, see [REFERENCE.md](REFERENCE.md).

For multi-step analysis or when results need interpretation, consider using the
`sql-analyst` agent which combines these tools with reasoning.
