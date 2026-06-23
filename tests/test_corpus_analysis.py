import sys
import os
from pathlib import Path

# Add scripts directory to path to allow importing from kebab-case directory
sys.path.append(os.path.abspath("skills/sql-lineage/scripts"))

from corpus_analysis import analyze_corpus, resolve_files, format_as_markdown

FIXTURE_DIR = Path(__file__).parent / "fixtures" / "corpus"


def _run(min_co_join: int = 2):
    files = resolve_files([str(FIXTURE_DIR)])
    return analyze_corpus(files, dialect="redshift", schema=None, min_co_join=min_co_join)


def test_files_analyzed_and_skipped():
    result = _run()
    assert result["success"]
    assert result["files_analyzed"] == 5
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
    assert c["co_join_count"] == 3


def test_consolidates_files_correct():
    result = _run()
    c = result["candidates"][0]
    assert sorted(c["consolidates_files"]) == ["q1.sql", "q2.sql", "q3.sql"]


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
    result = _run(min_co_join=5)
    assert result["candidates"] == []


def test_empty_directory_yields_no_candidates():
    empty = Path(__file__).parent / "fixtures" / "empty_corpus"
    empty.mkdir(exist_ok=True)
    # Ensure dir is empty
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
    result = _run(min_co_join=5)
    md = format_as_markdown(result)
    assert "No strong model candidates found" in md
