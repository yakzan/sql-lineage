---
name: discover-models
description: Discover candidate dbt models from a folder of SQL queries
arguments:
  - name: directory
    description: Directory containing .sql files (or @file.sql references)
    required: true
  - name: dialect
    description: SQL dialect (redshift, snowflake, bigquery, etc.)
    required: false
---

# /discover-models

Discover which tables are repeatedly joined together across a corpus of ad-hoc
SQL files, and propose candidate dbt models to consolidate them. Also surfaces
repeated CTE shapes — the same join work rebuilt across multiple files.

## Instructions

When the user runs `/discover-models`, analyze the corpus and propose models.
**Propose only — never write files to the user's project.**

## Execution

```bash
uv run ${CLAUDE_PLUGIN_ROOT}/skills/sql-lineage/scripts/corpus_analysis.py \
  "$directory" --format json ${dialect:+--dialect "$dialect"}
```

Then, as the dbt-model-architect agent:

1. Review `candidates[]`. Only surface candidates you judge self-evident.
2. If none qualify, say "no strong model candidates found" and explain why.
3. For each candidate, propose in chat:
   - A suggested model name (snake_case)
   - The tables it groups, with stable join keys
   - Which ad-hoc files it consolidates
   - A `{{ ref() }}`-based SELECT stub using the stable join keys
   - A one-line rationale
4. Review `repeated_ctes[]`. For each group, propose a shared intermediate
   model that consolidates the structurally-identical CTEs:
   - A suggested shared model name (snake_case)
   - The base tables and join keys
   - Which files/CTEs it replaces
   - A `{{ ref() }}`-based stub
   - A note that column selection should be merged by the analyst
5. If both lists are empty, say "no strong candidates or repeated CTEs found".
6. Offer to draft `schema.yml` test entries on request.

## Follow-up Suggestions

After presenting proposals, suggest:
- `/trace-field <column>` for deeper lineage on a specific column
- Running with `--min-co-join 3` to filter for stronger signals on larger corpora
- Providing a `--schema` JSON file if queries use `SELECT *`
