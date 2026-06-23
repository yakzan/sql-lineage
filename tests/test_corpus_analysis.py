import sys
import os
from pathlib import Path

import pytest

# Add scripts directory to path to allow importing from kebab-case directory
sys.path.append(os.path.abspath("skills/sql-lineage/scripts"))

from corpus_analysis import (
    analyze_corpus,
    resolve_files,
    format_as_markdown,
    normalize_join_key,
)

FIXTURE_DIR = Path(__file__).parent / "fixtures" / "corpus"


def _run(min_co_join: int = 2, max_candidates: int = 10):
    files = resolve_files([str(FIXTURE_DIR)])
    return analyze_corpus(
        files,
        dialect="redshift",
        schema=None,
        min_co_join=min_co_join,
        max_candidates=max_candidates,
    )


# --------------------------------------------------------------------------
# Existing tests (updated for q6/q7 fixtures and the new key-stability schema)
# --------------------------------------------------------------------------


def test_files_analyzed_and_skipped():
    result = _run()
    assert result["success"]
    # q1-q7 analyze (7), broken.sql skipped (1).
    assert result["files_analyzed"] == 7
    assert result["files_skipped"] == 1
    skipped = result["skipped_files"][0]
    assert "broken.sql" in skipped["file"]
    assert skipped["error"]


def test_single_candidate_for_recurring_group():
    result = _run()
    cands = result["candidates"]
    assert len(cands) == 1
    c = cands[0]
    assert set(c["tables"]) == {"orders", "users", "order_items"}
    # q1, q2, q3, q6, q7 all join the recurring group.
    assert c["co_join_count"] == 5


def test_consolidates_files_correct():
    result = _run()
    c = result["candidates"][0]
    assert sorted(c["consolidates_files"]) == [
        "q1.sql", "q2.sql", "q3.sql", "q6.sql", "q7.sql",
    ]


def test_stable_join_key_present():
    result = _run()
    c = result["candidates"][0]
    stable = c["join_key_stability"]["stable_keys"]
    assert any(
        "orders.id" in k and "order_items.order_id" in k for k in stable
    ), f"Expected orders/order_items join key in stable_keys, got {stable}"


def test_orders_filter_column_hint():
    result = _run()
    hints = result["candidates"][0]["table_column_hints"]["orders"]
    filtered_cols = [h["column"] for h in hints["filtered"]]
    assert "status" in filtered_cols


def test_order_items_aggregated_column_hint():
    result = _run()
    hints = result["candidates"][0]["table_column_hints"]["order_items"]
    agg_cols = [h["column"] for h in hints["aggregated"]]
    assert "quantity" in agg_cols


def test_no_candidate_for_products_group():
    result = _run()
    for c in result["candidates"]:
        assert "products" not in c["tables"], "products should not appear (only 1 occurrence)"


def test_no_candidate_involving_events():
    result = _run()
    for c in result["candidates"]:
        assert "events" not in c["tables"], "events is single-table, no co-join"


def test_ctes_excluded_from_candidates():
    """CTE names (active_users, recent_orders, user_tiers) must not appear
    as candidate tables — only base source tables should."""
    result = _run()
    c = result["candidates"][0]
    for t in c["tables"]:
        assert t not in {"active_users", "recent_orders", "user_tiers", "ranked"}


def test_hot_columns_exclude_ctes():
    result = _run()
    tables = set(result["hot_columns"].keys())
    assert "active_users" not in tables
    assert "recent_orders" not in tables
    assert "user_tiers" not in tables
    assert "ranked" not in tables
    assert "orders" in tables
    assert "events" in tables


def test_min_co_join_above_threshold_yields_no_candidates():
    # 5 occurrences now; threshold 6 yields nothing.
    result = _run(min_co_join=6)
    assert result["candidates"] == []


def test_empty_directory_yields_no_candidates():
    empty = Path(__file__).parent / "fixtures" / "empty_corpus"
    empty.mkdir(exist_ok=True)
    for f in empty.glob("*.sql"):
        f.unlink()
    files = resolve_files([str(empty)])
    result = analyze_corpus(files, dialect="redshift", schema=None, min_co_join=2)
    assert result["success"]
    assert result["files_analyzed"] == 0
    assert result["candidates"] == []


def test_markdown_contains_candidate_and_skipped():
    result = _run()
    md = format_as_markdown(result)
    assert "dbt Model Discovery" in md
    assert "order_items" in md
    assert "Skipped Files" in md
    assert "broken.sql" in md


def test_markdown_no_candidates_message():
    result = _run(min_co_join=6)
    md = format_as_markdown(result)
    assert "No strong model candidates found" in md


# --------------------------------------------------------------------------
# Pass 1: A — compound join keys
# --------------------------------------------------------------------------


def test_compound_join_key_both_pairs_emitted():
    """q6.sql joins on o.id = oi.order_id AND o.tenant_id = oi.tenant_id.
    Both normalized pairs must appear in join_key_stability.keys."""
    result = _run()
    c = result["candidates"][0]
    keys = {e["key"] for e in c["join_key_stability"]["keys"]}
    assert "order_items.order_id = orders.id" in keys
    assert "order_items.tenant_id = orders.tenant_id" in keys, (
        f"Compound key second pair missing; got {keys}"
    )


def test_compound_join_condition_normalized_to_two_pairs():
    """The raw compound condition should be normalized into a list of 2 pairs
    in join_conditions[*].normalized."""
    result = _run()
    c = result["candidates"][0]
    compound = [
        jc for jc in c["join_conditions"]
        if "tenant_id" in jc["condition"]
    ]
    assert compound, "Expected a compound (tenant_id) join condition"
    assert len(compound[0]["normalized"]) == 2


# --------------------------------------------------------------------------
# Pass 1: B — filter scope (CTE-internal WHERE)
# --------------------------------------------------------------------------


def test_filters_from_cte_internal_where():
    """q3.sql filters o.created_at inside the recent_orders CTE. That filter
    should be attributed to the orders table (fix B: find_all vs find)."""
    result = _run()
    hints = result["candidates"][0]["table_column_hints"]["orders"]
    filtered = {h["column"]: h["count"] for h in hints["filtered"]}
    # created_at appears in q1 (root WHERE), q3 (CTE-internal WHERE), q7 (root).
    assert "created_at" in filtered
    assert filtered["created_at"] >= 2, (
        f"CTE-internal filter not counted; created_at count = {filtered.get('created_at')}"
    )


# --------------------------------------------------------------------------
# Pass 1: C — rich stable-key reporting
# --------------------------------------------------------------------------


def test_unstable_join_key_reported_with_occurrences():
    """q7.sql joins users on billing_user_id instead of user_id, so the
    orders.user_id = users.id key should be present but NOT stable."""
    result = _run()
    c = result["candidates"][0]
    entries = {e["key"]: e for e in c["join_key_stability"]["keys"]}
    assert "orders.user_id = users.id" in entries
    e = entries["orders.user_id = users.id"]
    assert e["stable"] is False
    assert e["occurrences"] >= 2, f"Expected >=2 occurrences, got {e['occurrences']}"


def test_stable_key_marked_stable_true():
    """The order_items.order_id = orders.id key is present in all 5 files."""
    result = _run()
    c = result["candidates"][0]
    entries = {e["key"]: e for e in c["join_key_stability"]["keys"]}
    e = entries["order_items.order_id = orders.id"]
    assert e["stable"] is True
    assert e["occurrences"] == c["co_join_count"]


def test_billing_key_appears_once():
    """q7's billing_user_id variant should appear with occurrences == 1."""
    result = _run()
    c = result["candidates"][0]
    entries = {e["key"]: e for e in c["join_key_stability"]["keys"]}
    assert "orders.billing_user_id = users.id" in entries
    assert entries["orders.billing_user_id = users.id"]["occurrences"] == 1


# --------------------------------------------------------------------------
# Pass 1: D — clean markdown join conditions
# --------------------------------------------------------------------------


def test_markdown_shows_normalized_join_conditions():
    """Markdown should show the normalized form, not the Redshift-quoted raw."""
    result = _run()
    md = format_as_markdown(result)
    assert "(normalized)" in md
    # Should NOT contain the ugly quoted form.
    assert '"o"."id" = "oi"."order_id"' not in md


def test_markdown_shows_stable_and_other_keys_separately():
    result = _run()
    md = format_as_markdown(result)
    assert "Stable join keys" in md
    assert "Other join keys" in md
    assert "x2 of 5" in md or "x1 of 5" in md


# --------------------------------------------------------------------------
# Pass 1: T — --max-candidates
# --------------------------------------------------------------------------


def test_max_candidates_truncation():
    """With max_candidates=0, no candidates are returned and truncated=True."""
    result = _run(max_candidates=0)
    assert result["candidates"] == []
    summary = result["candidate_summary"]
    assert summary["truncated"] is True
    assert summary["total"] == 1
    assert summary["shown"] == 0
    assert summary["max_candidates"] == 0


def test_max_candidates_default_not_truncated():
    result = _run()
    summary = result["candidate_summary"]
    assert summary["truncated"] is False
    assert summary["shown"] == 1
    assert summary["total"] == 1


def test_max_candidates_markdown_truncation_note():
    result = _run(max_candidates=0)
    md = format_as_markdown(result)
    # No candidates -> the "no strong candidates" message appears (not the
    # truncation note, since 0 shown is reported as empty).
    assert "No strong model candidates found" in md


def test_max_candidates_one_shows_truncation_note():
    # Force 2 candidates by lowering min_co_join to 1 (single-table noise
    # still won't appear, but the products/events groups at count 1 will).
    result = _run(min_co_join=1, max_candidates=1)
    summary = result["candidate_summary"]
    if summary["total"] > 1:
        md = format_as_markdown(result)
        assert "Showing top" in md
        assert "Raise `--max-candidates`" in md


# --------------------------------------------------------------------------
# Pass 1: K — helper unit tests
# --------------------------------------------------------------------------


def test_normalize_join_key_compound():
    """A compound AND condition returns BOTH normalized pairs."""
    cond = "o.id = oi.order_id AND o.tenant_id = oi.tenant_id"
    alias_map = {"o": "orders", "oi": "order_items"}
    keys = normalize_join_key(cond, alias_map, "redshift")
    assert len(keys) == 2
    assert "order_items.order_id = orders.id" in keys
    assert "order_items.tenant_id = orders.tenant_id" in keys


def test_normalize_join_key_resolves_aliases():
    cond = "o.user_id = u.id"
    alias_map = {"o": "orders", "u": "users"}
    keys = normalize_join_key(cond, alias_map, "redshift")
    assert keys == ["orders.user_id = users.id"]


def test_normalize_join_key_unparseable_returns_empty():
    keys = normalize_join_key("this is not sql", {}, "redshift")
    assert keys == []


def test_normalize_join_key_empty_returns_empty():
    assert normalize_join_key("", {}, "redshift") == []


def test_resolve_files_mixed_dir_and_at_file():
    """resolve_files accepts a directory and @file refs together."""
    q1 = FIXTURE_DIR / "q1.sql"
    files = resolve_files([str(FIXTURE_DIR), f"@{q1}"])
    names = {f.name for f in files}
    assert "q1.sql" in names
    assert "broken.sql" in names


def test_resolve_files_missing_path_exits():
    with pytest.raises(SystemExit):
        resolve_files(["/no/such/path/exists/here"])


# --------------------------------------------------------------------------
# Pass 1: E — self-join caveat (documented, behavior confirmed)
# --------------------------------------------------------------------------


def test_self_join_not_surfaced_as_candidate():
    """Self-referential joins (users u1 JOIN users u2) collapse to a single-
    table frozenset and are intentionally NOT surfaced in v1. This test
    documents that behavior so a future change is deliberate."""
    import tempfile
    with tempfile.NamedTemporaryFile("w", suffix=".sql", delete=False) as tf:
        tf.write(
            "SELECT u1.name AS manager, u2.name AS report "
            "FROM users u1 JOIN users u2 ON u1.id = u2.manager_id"
        )
        path = tf.name
    try:
        files = resolve_files([f"@{path}"])
        result = analyze_corpus(files, dialect="redshift", schema=None, min_co_join=1)
        # No candidate: the frozenset {"users"} has size 1, so no co-join group.
        assert result["candidates"] == []
    finally:
        os.unlink(path)
