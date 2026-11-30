"""Run with:  pytest -q
Integration tests need a PostgreSQL with the warehouse schema; set WAREHOUSE_DSN
(e.g. postgresql://etl:etl@localhost:5433/warehouse_test while `docker compose up` runs).
Use the warehouse_test database, never the pipeline's own warehouse.
"""

import os
from datetime import date, timedelta

import pytest

from etl import generator, pipeline

DAY = date(2026, 11, 1)


def test_export_is_deterministic():
    a, b = generator.build_export(DAY), generator.build_export(DAY)
    assert a.orders == b.orders and a.order_items == b.order_items


def test_export_differs_between_days():
    assert generator.build_export(DAY).orders != generator.build_export(DAY + timedelta(days=1)).orders


def test_export_contains_dirty_rows():
    exp = generator.build_export(DAY)
    assert any(o["customer_id"] == "" for o in exp.orders) or \
        any(o["status"] == "unknown" for o in exp.orders) or \
        any("/" in o["order_ts"] for o in exp.orders)
    assert any(int(i["quantity"]) <= 0 for i in exp.order_items)


def _stats(staged=100, accepted=95, rejected=5):
    return {t: {"staged": staged, "accepted": accepted, "rejected": rejected}
            for t in pipeline.TABLES}


def test_quality_gate_passes_on_clean_numbers():
    pipeline.quality_check(_stats(), {t: 100 for t in pipeline.TABLES})


def test_quality_gate_catches_unreconciled_counts():
    with pytest.raises(pipeline.DataQualityError, match="!= staged"):
        pipeline.quality_check(_stats(accepted=90), {t: 100 for t in pipeline.TABLES})


def test_quality_gate_catches_high_reject_ratio():
    with pytest.raises(pipeline.DataQualityError, match="reject ratio"):
        pipeline.quality_check(_stats(accepted=80, rejected=20), {t: 100 for t in pipeline.TABLES})


DSN = os.environ.get("WAREHOUSE_DSN")


@pytest.mark.skipif(not DSN, reason="set WAREHOUSE_DSN to run integration tests")
def test_rerunning_a_day_changes_nothing(tmp_path):
    psycopg = pytest.importorskip("psycopg")
    conn = psycopg.connect(DSN)

    def run(d):
        raw = pipeline.extract(d, tmp_path)
        assert pipeline.load_raw(conn, d, tmp_path) == raw
        stats = pipeline.transform(conn, d)
        pipeline.quality_check(stats, raw)

    def snapshot():
        with conn.cursor() as cur:
            cur.execute("""
                SELECT (SELECT count(*) FROM raw.orders),
                       (SELECT count(*) FROM clean.order_items),
                       (SELECT count(*) FROM audit.rejected_rows),
                       (SELECT md5(string_agg(o::text, ',' ORDER BY order_id))
                          FROM (SELECT order_id, status, updated_at FROM clean.orders) o)
            """)
            return cur.fetchone()

    test_day = date(2030, 1, 1)  # far from the DAG's dates
    run(test_day)
    before = snapshot()
    run(test_day)
    run(test_day)
    assert snapshot() == before
    conn.close()
