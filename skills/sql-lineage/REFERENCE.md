# SQL Lineage Reference

## sqlglot Core Concepts

### Abstract Syntax Tree (AST)
Every SQL query is parsed into a tree structure where each node represents a SQL element:
- `exp.Select` - SELECT statement
- `exp.Column` - Column reference
- `exp.Table` - Table reference
- `exp.CTE` - Common Table Expression
- `exp.Subquery` - Subquery
- `exp.Join` - JOIN clause

### Scopes
A scope represents a logical block of SQL with its own column namespace:
- Root query scope
- CTE scopes
- Subquery scopes
- UNION branch scopes

### Column Qualification
The process of adding table prefixes to all column references:
- `SELECT id` → `SELECT users.id`
- Required for accurate lineage when columns are ambiguous

## Script API Details

### trace_column.py

**Arguments:**
- `sql` (positional): SQL query string or `@filepath` to read from file
- `--column, -c`: Column name to trace (required)
- `--dialect, -d`: SQL dialect (default: auto-detect)
- `--schema, -s`: JSON schema string or `@filepath`
- `--format, -f`: Output format: `json` (default), `tree`, `html`

**Output (JSON):**
```json
{
  "success": true,
  "column": "user_id",
  "nodes": [
    {
      "depth": 0,
      "name": "user_id",
      "expression": "t.user_id AS user_id",
      "type": "derived"
    },
    {
      "depth": 0,
      "name": "t.user_id",
      "expression": "orders.id AS user_id",
      "type": "derived"
    },
    {
      "depth": 0,
      "name": "orders.id",
      "expression": "orders AS orders",
      "type": "table",
      "table": "orders",
      "column": "orders.id"
    }
  ],
  "edges": [
    {"from": 1, "to": 0},
    {"from": 2, "to": 1}
  ],
  "source_tables": ["orders"]
}
```

The output is a directed graph where `edges` connect nodes (child → parent).

### analyze_query.py

**Arguments:**
- `sql` (positional): SQL query string or `@filepath`
- `--dialect, -d`: SQL dialect
- `--schema, -s`: JSON schema
- `--output, -o`: Output file path
- `--format, -f`: Output format: `json` (default), `markdown`

**Output (JSON):**
```json
{
  "success": true,
  "query_type": "SELECT",
  "dialect": null,
  "tables": [
    {"name": "orders", "alias": "o", "schema": null},
    {"name": "users", "alias": "u", "schema": null}
  ],
  "ctes": [],
  "columns": [
    {
      "output_position": 1,
      "output_name": "user_name",
      "expression": "u.name AS user_name",
      "transformation": "renamed",
      "sources": [{"table": "u", "column": "name"}],
      "data_type": "UNKNOWN"
    },
    {
      "output_position": 2,
      "output_name": "total",
      "expression": "SUM(o.amount) AS total",
      "transformation": "aggregated",
      "sources": [{"table": "o", "column": "amount"}],
      "data_type": "NUMERIC",
      "aggregation": {
        "function": "SUM",
        "input_columns": ["o.amount"]
      },
      "grouped_by": ["u.name"]
    }
  ],
  "joins": [
    {
      "type": "INNER",
      "table": "users",
      "condition": "o.user_id = u.id"
    }
  ],
  "filters": [],
  "group_by": [],
  "order_by": [],
  "aggregations": [],
  "window_functions": []
}
```

### impact_analysis.py

**Arguments:**
- `sql` (positional): SQL query string or `@filepath`
- `--source-column, -c`: Source column to analyze (required). Can be `table.column` or just `column`
- `--dialect, -d`: SQL dialect (default: redshift)
- `--format, -f`: Output format: `json` (default), `tree`, `graph`
- `--max-expr-length`: Maximum length for expression strings (default: unlimited)
- `--max-sources`: Maximum number of available source columns to return (default: unlimited)
- `--summary-only`: Omit expression fields for lightweight output (ideal for agents)
- `--include-line-numbers`: Include line numbers where CTEs and SELECT are defined
- `--include-graph`: Include a node/edge graph in JSON (or use `-f graph` to emit only the graph)
- `--diff-old / --diff-new`: Compare two SQL versions for the same source column (reverse-lineage diff)
- Diff mode supports `json`/`graph` output only and requires full expressions (no `--summary-only` or `--max-expr-length`).
- Columns are qualified with sqlglot’s `qualify`, so both table aliases and base table names are accepted (e.g., `o.status` or `orders.status`).
- UNION branches are analyzed separately; source columns remain branch-specific (e.g., `orders.status` vs `archived_orders.status`).
- Inline subqueries are traversed like anonymous CTEs, so impact flows through them as well:
  ```sql
  SELECT t.doubled FROM (SELECT amount * 2 AS doubled FROM orders) t
  -- Changing orders.amount correctly impacts output.doubled
  ```

**Output (JSON):**
```json
{
  "success": true,
  "source_column": "orders.status",
  "impact_summary": {
    "output_columns_affected": 2,
    "cte_columns_affected": 5,
    "total_affected": 7
  },
  "impacted_output_columns": [
    {
      "column": "status_flag",
      "position": 3,
      "expression": "CASE WHEN status > 90 THEN 'cancelled' END"
    }
  ],
  "impacted_cte_columns": [
    {
      "cte": "order_stats",
      "column": "cancel_count",
      "expression": "SUM(CASE WHEN status = 91 THEN 1 END)"
    }
  ],
  "available_source_columns": ["orders.id", "orders.status", "orders.amount"]
}
```

**Output with `--include-line-numbers`:**
```json
{
  "success": true,
  "line_numbers": {
    "cte:order_stats": 2,
    "cte:metrics": 8,
    "final_select": 15
  },
  "impacted_cte_columns": [
    {
      "cte": "order_stats",
      "column": "cancel_count",
      "line_hint": 2
    }
  ]
}
```

**Output with `--summary-only`:**
Omits the `expression` field from all columns, reducing output size significantly for large queries.

**Graph output (`-f graph` or `--include-graph`):**
Returns a machine-parseable structure:
```json
{
  "nodes": [
    {"id": "orders.status", "kind": "source", "label": "orders.status"},
    {"id": "output.status_flag", "kind": "output", "column": "status_flag", "label": "output.status_flag"}
  ],
  "edges": [{"source": "orders.status", "target": "output.status_flag"}]
}
```
Node `kind` values: `source`, `output`, `cte`, `subquery`.

**Diff impact (`--diff-old/--diff-new`):**
Requires full expressions (no summary/truncation) and outputs `json` or `graph`.
```json
{
  "success": true,
  "source_column": "orders.status",
  "diff_summary": {
    "outputs_added": 1,
    "outputs_removed": 0,
    "outputs_changed": 0,
    "ctes_added": 0,
    "ctes_removed": 0,
    "ctes_changed": 1
  },
  "outputs": {
    "added": [{"column": "new_flag", "position": 4, "expression": "..."}],
    "removed": [],
    "changed": []
  },
  "ctes": {
    "added": [],
    "removed": [],
    "changed": [
      {
        "name": "order_stats.cancel_rate",
        "old": {"cte": "order_stats", "column": "cancel_rate", "expression": "canceled / total"},
        "new": {"cte": "order_stats", "column": "cancel_rate", "expression": "canceled / NULLIF(total, 0)"}
      }
    ]
  },
  "graphs": null
}
```
When `--include-graph` is used with diff, `graphs` contains `{"old": {...}, "new": {...}}`.

**Agent Workflow Pattern:**
For large queries with many CTEs, use the two-phase approach:
```bash
# Phase 1: Get lightweight impact map
uv run impact_analysis.py @query.sql -c status --summary-only --include-line-numbers

# Phase 2: Read specific CTE lines if needed (using the line_hint)
# The agent can use Read tool with offset/limit to fetch just those lines
```

**Data Type Inference:**

| Expression Type | Inferred Type |
|----------------|---------------|
| COUNT(*), COUNT(col) | BIGINT |
| SUM(col) | NUMERIC |
| AVG(col) | DOUBLE |
| MIN/MAX(col) | INHERITED |
| CAST(x AS TYPE) | TYPE |
| CASE with strings | VARCHAR |
| CASE with numbers | NUMERIC |
| Arithmetic (+, -, *, /) | NUMERIC |
| EXTRACT(... FROM date) | INTEGER |

### corpus_analysis.py

Discover candidate dbt models from a corpus of ad-hoc SQL files. Aggregates
which tables are repeatedly joined together and emits raw structural signals
(no model naming, layering, or `{{ ref() }}` stubs — that is the agent's job).

**Arguments:**
- `inputs` (positional, one or more): directory of `.sql` files (globbed
  recursively), `@file.sql` references, or bare file paths.
- `--dialect, -d`: SQL dialect (default: redshift)
- `--schema, -s`: JSON schema string or `@filepath` (shared across all files)
- `--min-co-join`: Minimum co-occurrence to flag a candidate (default: 2)
- `--max-candidates`: Maximum candidates to return (default: 10; 0 returns none)
- `--format, -f`: Output format: `json` (default), `markdown`

**Design notes:**
- CTE names and subquery aliases are excluded from candidates; only base source
  tables are considered for co-join grouping.
- Self-referential joins (e.g. `users u1 JOIN users u2`) are NOT surfaced as
  candidates in v1 — they collapse to a single-table set with no co-join group.
- Column hints are per-source-table frequency counts only. Computed/derived
  columns are NOT reconciled across files.
- Compound join keys (`ON a.id = b.id AND a.tenant = b.tenant`) are split into
  separate normalized pairs so each key is tracked independently.
- Filter column hints include WHERE clauses at ALL scopes (root + CTEs +
  subqueries), consistent with the selected/aggregated hint scope.
- Files that fail to parse are collected in `skipped_files[]`; the run never
  aborts on one bad file.
- `candidates: []` is a valid result when the corpus is sporadic.

**Output (JSON)** — example from two files joining `orders`+`users`+`order_items`:
```json
{
  "success": true,
  "dialect": "redshift",
  "files_analyzed": 2,
  "files_skipped": 0,
  "skipped_files": [],
  "candidates": [
    {
      "candidate_id": "c1",
      "tables": ["order_items", "orders", "users"],
      "co_join_count": 2,
      "consolidates_files": ["a.sql", "b.sql"],
      "join_conditions": [
        {
          "condition": "\"u\".\"id\" = \"o\".\"user_id\"",
          "normalized": ["o.user_id = u.id"],
          "occurrences": 2
        },
        {
          "condition": "\"o\".\"id\" = \"oi\".\"order_id\" AND \"o\".\"tenant_id\" = \"oi\".\"tenant_id\"",
          "normalized": ["o.id = oi.order_id", "o.tenant_id = oi.tenant_id"],
          "occurrences": 1
        }
      ],
      "join_key_stability": {
        "keys": [
          {"key": "order_items.order_id = orders.id", "occurrences": 2, "stable": true},
          {"key": "order_items.tenant_id = orders.tenant_id", "occurrences": 1, "stable": false},
          {"key": "orders.user_id = users.id", "occurrences": 1, "stable": false}
        ],
        "stable_keys": ["order_items.order_id = orders.id"],
        "total_distinct_keys": 3
      },
      "table_column_hints": {
        "orders": {
          "files": 2,
          "selected": [{"column": "id", "count": 2}, {"column": "status", "count": 2}],
          "filtered": [{"column": "status", "count": 2}, {"column": "tenant_id", "count": 1}],
          "aggregated": []
        }
      }
    }
  ],
  "candidate_summary": {
    "total": 1,
    "shown": 1,
    "truncated": false,
    "max_candidates": 10
  },
  "hot_columns": {
    "orders": {"selected": ["id", "status", "amount"], "filtered": ["status"], "aggregated": []}
  }
}
```

**Candidate fields:**
- `tables` — base source tables joined together (sorted, CTEs excluded)
- `co_join_count` — number of files in which this exact table set co-occurs
- `consolidates_files` — the files where the co-join appears
- `join_conditions` — raw join condition SQL with a `normalized` list (one entry
  per equality in the condition; compound `AND` conditions yield multiple
  entries), ranked by occurrence
- `join_key_stability.keys` — per normalized key: `{key, occurrences, stable}`
  where `stable` means present in *every* occurrence (`occurrences == co_join_count`)
- `join_key_stability.stable_keys` — convenience list of keys where `stable: true`
- `table_column_hints` — per-table columns that are selected / filtered /
  aggregated across the files in this candidate

**Top-level fields:**
- `candidate_summary` — `{total, shown, truncated, max_candidates}`; `truncated`
  is true when `--max-candidates` capped the result

**Markdown format** renders a section per candidate (stable keys separated from
near-stable keys with occurrence counts), plus a skipped-files section, or a
"No strong model candidates found" message when empty. When truncated, a note
directs the user to raise `--max-candidates`. A "Repeated CTE Shapes" section
appears when structurally identical CTEs are found across files.

**Repeated CTE detection (`repeated_ctes[]`):**
CTEs are fingerprinted by their structural shape — base tables (excluding CTE
references), normalized join keys, and column-transformation type counts
(passthrough/renamed/aggregated/derived/window). Column names, aliases, and
expressions are deliberately NOT part of the fingerprint. Two CTEs with the
same fingerprint are doing the same join work and are candidates for
consolidation into a shared dbt intermediate model.

Groups spanning ≥ `--min-co-join` distinct files are emitted:
```json
{
  "repeated_cte_id": "r1",
  "count": 2,
  "distinct_files": 2,
  "ctes": [
    {"file": "q3.sql", "cte_name": "recent_orders"},
    {"file": "q8.sql", "cte_name": "shipped_order_summary"}
  ],
  "fingerprint": {
    "base_tables": ["order_items", "orders", "users"],
    "join_keys": ["order_items.order_id = orders.id", "orders.user_id = users.id"],
    "shape": {"aggregated": 2, "renamed": 5, "window": 0}
  },
  "shared_base_tables": ["order_items", "orders", "users"],
  "note": "These CTEs share the same structural fingerprint..."
}
```

## Advanced Patterns

### Tracing Through CTEs
```sql
WITH
  step1 AS (SELECT id, amount FROM raw_orders),
  step2 AS (SELECT id, amount * 1.1 AS adjusted FROM step1)
SELECT id, adjusted FROM step2
```
The lineage for `adjusted` traces: step2.adjusted → step1.amount → raw_orders.amount

### Handling SELECT *
Without schema, SELECT * columns are marked as "unknown_source".
With schema, each column is fully traced.

### UNION Queries
Each branch is analyzed separately, with columns matched by position.

## Error Handling

Common errors and solutions:
- `ParseError`: Invalid SQL syntax - check dialect setting
- `Cannot find column 'x'`: Column not in SELECT list - check column name
- `Ambiguous column`: Provide schema or use qualified column names

## Performance Notes

- AST parsing is fast (~10ms for typical queries)
- Lineage computation scales with query complexity
- Large schemas can be provided via file to avoid shell escaping
