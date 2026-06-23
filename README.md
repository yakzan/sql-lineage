# SQL Lineage

Deterministic SQL analysis using sqlglot AST parsing. Trace column lineage, understand query transformations, and debug field origins with certainty.

## Why AST-Based Analysis?

Unlike pattern matching or LLM-based approaches, AST (Abstract Syntax Tree) parsing provides:
- **Deterministic results** - same query always produces same analysis
- **Complete accuracy** - no guessing about column origins
- **Complex query support** - handles CTEs, subqueries, JOINs, UNIONs, window functions

## Quick Start

Requires [uv](https://docs.astral.sh/uv/) (Python package manager).

```bash
# Trace where a column comes from
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py \
  "SELECT user_id FROM (SELECT id AS user_id FROM users) t" \
  --column user_id

# Analyze full query structure
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/analyze_query.py \
  "SELECT a.id, b.name FROM users a JOIN profiles b ON a.id = b.user_id" \
  --format markdown
```

## Scripts

### trace_column.py
Trace a column's lineage back to source tables.

```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py "SQL" --column COLUMN [OPTIONS]

Options:
  -c, --column    Column name to trace (required)
  -d, --dialect   SQL dialect (bigquery, snowflake, postgres, mysql, etc.)
  -s, --schema    JSON schema for disambiguation
  -f, --format    Output: json (default), tree, html
```

### analyze_query.py
Extract all columns, tables, joins, and transformations.

```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/analyze_query.py "SQL" [OPTIONS]

Options:
  -d, --dialect   SQL dialect
  -s, --schema    JSON schema
  -f, --format    Output: json (default), markdown
  -o, --output    Write to file instead of stdout
```

### extract_tables.py
List all tables referenced in a query.

```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/extract_tables.py "SQL" [OPTIONS]

Options:
  -d, --dialect   SQL dialect
  --names-only    Output only table names (one per line)
```

### qualify_columns.py
Add table prefixes to all column references.

```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/qualify_columns.py "SQL" [OPTIONS]

Options:
  -d, --dialect   SQL dialect
  -s, --schema    JSON schema (recommended)
  --sql-only      Output only the qualified SQL
```

### impact_analysis.py
Reverse lineage: find all columns affected by changing a source column.

```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/impact_analysis.py "SQL" --source-column COLUMN [OPTIONS]

Options:
  -c, --source-column     Source column to analyze (required)
  -d, --dialect           SQL dialect (default: redshift)
  -f, --format            Output: json (default), tree, graph
  --max-expr-length       Max expression length (default: unlimited)
  --max-sources           Max source columns to return (default: unlimited)
  --summary-only          Omit expressions for lightweight output (agent-friendly)
  --include-line-numbers  Include line numbers where CTEs are defined
  --include-graph         Embed node/edge graph in JSON (or use -f graph)
  --diff-old / --diff-new Compare two SQL versions for the same source column
  # Diff mode uses json/graph only and requires full expressions (no summary/truncation).
  # Columns are qualified, so you can target either aliases or base table names.
  # UNION branches keep their own sources (orders.status vs archived_orders.status).
  # Inline subqueries are traversed like anonymous CTEs.
```

### corpus_analysis.py
Discover candidate dbt models from a corpus of ad-hoc SQL files. Finds tables
that are repeatedly joined together and emits raw structural signals for the
agent/analyst to turn into model proposals.

```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/corpus_analysis.py ./queries [OPTIONS]

Options:
  -d, --dialect       SQL dialect (default: redshift)
  -s, --schema        JSON schema string or @filepath (shared across all files)
  --min-co-join N     Minimum co-occurrence to flag a candidate (default: 2)
  --max-candidates N  Maximum candidates to return (default: 10; 0 returns none)
  -f, --format        Output: json (default), markdown
  # CTEs and subquery aliases are excluded from candidates; only base tables count.
  # Self-referential joins (u1 JOIN u2) are not surfaced in v1.
  # Compound join keys (AND) are split into separate normalized pairs.
  # Column hints are per-table frequency only; derived columns are NOT reconciled across files.
  # Filter hints include WHERE clauses at all scopes (root + CTEs + subqueries).
  # Repeated CTE shapes (same base tables + join keys + transformation counts) are surfaced as repeated_ctes[].
  # Files that fail to parse are skipped (skipped_files[]); the run never aborts.
  # candidates: [] is a valid result when the corpus is sporadic.
```

## Supported SQL Dialects

| Dialect | Flag |
|---------|------|
| Google BigQuery | `--dialect bigquery` |
| Snowflake | `--dialect snowflake` |
| PostgreSQL | `--dialect postgres` |
| MySQL | `--dialect mysql` |
| Amazon Redshift | `--dialect redshift` |
| Apache Spark SQL | `--dialect spark` |
| Databricks | `--dialect databricks` |
| DuckDB | `--dialect duckdb` |
| Trino/Presto | `--dialect trino` |
| Apache Hive | `--dialect hive` |
| SQLite | `--dialect sqlite` |
| SQL Server (T-SQL) | `--dialect tsql` |
| Oracle | `--dialect oracle` |

## Schema Format

For queries with `SELECT *` or ambiguous columns, provide schema as JSON:

```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py \
  "SELECT * FROM users JOIN orders ON users.id = orders.user_id" \
  --column email \
  --schema '{"users": {"id": "INT", "email": "VARCHAR"}, "orders": {"id": "INT", "user_id": "INT"}}'
```

Or from a file:
```bash
--schema @schema.json
```

## Claude Code Plugin Installation

This project is a Claude Code plugin. To install:

```bash
# Option 1: Symlink for development
ln -sfn $(pwd) ~/.claude/plugins/sql-lineage

# Option 2: Install from GitHub (when published)
# /plugin install github.com/your-username/sql-lineage-plugin
```

Once installed, use slash commands:
- `/trace-field` - Quick column lineage tracing
- `/sql-lineage` - Full query analysis
- `/discover-models` - Discover candidate dbt models from a folder of SQL files

## Examples

### Trace through CTEs
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py \
  "WITH step1 AS (SELECT id, amount FROM orders),
        step2 AS (SELECT id, amount * 1.1 AS adjusted FROM step1)
   SELECT adjusted FROM step2" \
  --column adjusted
```

### BigQuery-specific syntax
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/analyze_query.py \
  "SELECT PARSE_DATE('%Y%m%d', date_str) AS parsed FROM events" \
  --dialect bigquery
```

### HTML visualization
```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/trace_column.py \
  "SELECT ..." --column col --format html > lineage.html
```

## Development

### Running Tests

```bash
# Run all tests
uv run pytest tests/ -v

# Run specific test file
uv run pytest tests/test_trace_column.py -v
```

### Test Coverage

| Test File | Description | Tests |
|-----------|-------------|-------|
| `test_trace_column.py` | Column lineage tracing | 13 |
| `test_analyze_query.py` | Query analysis | 4 |
| `test_extract_tables.py` | Table extraction | 4 |
| `test_qualify_columns.py` | Column qualification | 5 |
| `test_list_ctes.py` | CTE listing | 5 |
| `test_new_features.py` | Expression truncation, depth limits, diagrams | 15 |
| `test_impact_analysis.py` | Impact analysis, self-ref resolution, data types, aggregation, summary/line-numbers, alias/base matching, UNION branches, graph export, diff impact, inline subqueries | 50 |
| `test_corpus_analysis.py` | dbt model discovery from a SQL corpus | 41 |

**Total: 138 tests**

## License

MIT
