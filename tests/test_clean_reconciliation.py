from __future__ import annotations

from decimal import Decimal
import os
from pathlib import Path
import subprocess

import duckdb

from pipelines.load_olist import TABLE_SPECS, load_olist_raw

REPO_ROOT = Path(__file__).resolve().parent.parent
DBT_PROJECT_DIR = REPO_ROOT / "dbt_project"


def _write_csvs(source_dir: Path, contents: dict[str, str]) -> None:
    for table_name, spec in TABLE_SPECS.items():
        (source_dir / spec.filename).write_bytes(contents[table_name].encode("utf-8"))


def _run_dbt_build(db_path: Path, target_dir: Path) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["OLIST_DB_PATH"] = str(db_path)
    return subprocess.run(
        [
            "uv",
            "run",
            "dbt",
            "build",
            "--exclude",
            "source:raw",
            "--indirect-selection",
            "cautious",
            "--project-dir",
            str(DBT_PROJECT_DIR),
            "--profiles-dir",
            str(DBT_PROJECT_DIR),
            "--target-path",
            str(target_dir),
        ],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
    )


def _base_csvs() -> dict[str, str]:
    return {
        "orders": (
            '"order_id","customer_id","order_status","order_purchase_timestamp",'
            '"order_approved_at","order_delivered_carrier_date",'
            '"order_delivered_customer_date","order_estimated_delivery_date"\n'
            '"ord_1","cust_1","delivered","2017-10-02 10:56:33",'
            '"2017-10-02 11:07:15","2017-10-04 19:55:00",'
            '"2017-10-10 21:25:13","2017-10-18 00:00:00"\n'
        ),
        "order_items": (
            '"order_id","order_item_id","product_id","seller_id",'
            '"shipping_limit_date","price","freight_value"\n'
            '"ord_1",1,"prod_1","sell_1","2017-10-06 11:07:15",58.90,13.29\n'
            '"ord_1",2,"prod_2","sell_1","2017-10-06 11:07:15",20.00,5.50\n'
        ),
        "products": (
            '"product_id","product_category_name","product_name_lenght",'
            '"product_description_lenght","product_photos_qty","product_weight_g",'
            '"product_length_cm","product_height_cm","product_width_cm"\n'
            '"prod_1","perfumaria",40,287,1,225,16,10,14\n'
            '"prod_2","",0,0,0,100,10,10,10\n'
        ),
        "customers": (
            '"customer_id","customer_unique_id","customer_zip_code_prefix",'
            '"customer_city","customer_state"\n'
            '"cust_1","uniq_1","01037","sao paulo","SP"\n'
        ),
        "category_translation": (
            "\ufeffproduct_category_name,product_category_name_english\r\n"
            "perfumaria,perfumery\r\n"
        ),
        "geolocation": (
            '"geolocation_zip_code_prefix","geolocation_lat","geolocation_lng",'
            '"geolocation_city","geolocation_state"\n'
            '"01037",-23.545621,-46.639292,"sao paulo","SP"\n'
        ),
        "order_payments": (
            '"order_id","payment_sequential","payment_type",'
            '"payment_installments","payment_value"\n'
            '"ord_1",1,"credit_card",2,45.00\n'
            '"ord_1",2,"voucher",1,30.00\n'
            '"ord_1",3,"voucher",1,22.69\n'
        ),
        "order_reviews": (
            '"review_id","order_id","review_score","review_comment_title",'
            '"review_comment_message","review_creation_date","review_answer_timestamp"\n'
            '"rev_1","ord_1",5,"Bom","Muito bom","2017-10-11 00:00:00","2017-10-11 12:00:00"\n'
            '"rev_2","ord_1",3,"Ok","Regular","2017-10-12 00:00:00","2017-10-12 12:00:00"\n'
        ),
        "sellers": (
            '"seller_id","seller_zip_code_prefix","seller_city","seller_state"\n'
            '"sell_1","01037","sao paulo","SP"\n'
        ),
    }


def test_enriched_preserves_item_sums_with_multi_payment_orders(tmp_path: Path) -> None:
    source_dir = tmp_path / "csvs"
    source_dir.mkdir()
    _write_csvs(source_dir, _base_csvs())

    db_path = tmp_path / "olist.duckdb"
    load_olist_raw(source_dir=source_dir, db_path=db_path)

    result = _run_dbt_build(db_path=db_path, target_dir=tmp_path / "target")
    assert result.returncode == 0, f"dbt build failed:\n{result.stdout}\n{result.stderr}"

    with duckdb.connect(str(db_path), read_only=True) as con:
        raw_sums = con.execute(
            "SELECT COUNT(*), SUM(CAST(price AS DECIMAL(12, 2))), "
            "SUM(CAST(freight_value AS DECIMAL(12, 2))) FROM raw.order_items"
        ).fetchone()
        enriched_sums = con.execute(
            "SELECT COUNT(*), SUM(CAST(price AS DECIMAL(12, 2))), "
            "SUM(CAST(freight_value AS DECIMAL(12, 2))) FROM clean.clean_order_items_enriched"
        ).fetchone()
        order_agg = con.execute(
            "SELECT DISTINCT order_total_payment_value, order_payment_count, "
            "order_review_count, order_avg_review_score "
            "FROM clean.clean_order_items_enriched"
        ).fetchall()

    assert enriched_sums == (2, Decimal("78.90"), Decimal("18.79"))
    assert enriched_sums == raw_sums
    assert order_agg == [(Decimal("97.69"), 3, 2, 4.0)]


def test_fk_cascade_quarantine_and_reconciliation(tmp_path: Path) -> None:
    csvs = _base_csvs()
    csvs["customers"] += '"cust_2","uniq_2","99999","cidade x","SP"\n'
    csvs["orders"] += (
        '"ord_bad","cust_2","delivered","2017-10-05 10:00:00",'
        '"2017-10-05 11:00:00","2017-10-06 10:00:00","","2017-10-20 00:00:00"\n'
    )
    csvs["products"] += '"prod_bad","perfumaria",10,20,1,0,10,10,10\n'
    csvs["order_items"] += (
        '"ord_bad",1,"prod_1","sell_1","2017-10-08 10:00:00",100.00,10.00\n'
        '"ord_1",3,"prod_bad","sell_1","2017-10-06 11:07:15",30.00,4.00\n'
    )
    csvs["order_payments"] += (
        '"ord_bad",1,"credit_card",1,110.00\n'
        '"ord_1",4,"not_defined",1,0.00\n'
    )
    csvs["order_reviews"] += (
        '"rev_bad","ord_bad",5,"","","2017-10-12 00:00:00","2017-10-12 12:00:00"\n'
    )
    # Duplicate invalid geolocation rows with identical zip/lat/lng + valid zip missing for cust_2
    csvs["geolocation"] += (
        '"53990",42.167250,-6.898559,"fernando de noronha","PE"\n'
        '"53990",42.167250,-6.898559,"fernando de noronha","PE"\n'
    )

    source_dir = tmp_path / "csvs"
    source_dir.mkdir()
    _write_csvs(source_dir, csvs)

    db_path = tmp_path / "olist.duckdb"
    load_olist_raw(source_dir=source_dir, db_path=db_path)

    result = _run_dbt_build(db_path=db_path, target_dir=tmp_path / "target")
    assert result.returncode == 0, f"dbt build failed:\n{result.stdout}\n{result.stderr}"

    with duckdb.connect(str(db_path), read_only=True) as con:
        quarantine = con.execute(
            "SELECT source_table, record_key, rejection_reason "
            "FROM clean.quarantine_records ORDER BY source_table, record_key"
        ).fetchall()
        quarantine_id_counts = con.execute(
            "SELECT COUNT(*), COUNT(DISTINCT quarantine_id) FROM clean.quarantine_records"
        ).fetchone()
        clean_customers_count = con.execute(
            "SELECT COUNT(*) FROM clean.clean_customers"
        ).fetchone()[0]
        clean_items_count = con.execute(
            "SELECT COUNT(*) FROM clean.clean_order_items"
        ).fetchone()[0]

    # cust_2 has a missing geo zip (99999) but passes customer validation -> kept via LEFT JOIN
    assert clean_customers_count == 2
    # Only the 2 valid items on ord_1 + prod_1/prod_2 remain
    assert clean_items_count == 2
    assert quarantine_id_counts[0] == quarantine_id_counts[1] == 9
    reasons_by_key = {(src, key): reason for src, key, reason in quarantine}
    assert reasons_by_key[("raw.orders", "ord_bad")] == "DELIVERED_WITHOUT_DELIVERY_DATE"
    assert reasons_by_key[("raw.products", "prod_bad")] == "INVALID_PHYSICAL_DIMENSIONS"
    assert reasons_by_key[("raw.order_items", "ord_bad|1")] == "PARENT_ORDER_QUARANTINED"
    assert reasons_by_key[("raw.order_items", "ord_1|3")] == "PARENT_PRODUCT_QUARANTINED"
    assert reasons_by_key[("raw.order_payments", "ord_bad|1")] == "PARENT_ORDER_QUARANTINED"
    assert (
        reasons_by_key[("raw.order_payments", "ord_1|4")]
        == "UNDEFINED_PAYMENT_TYPE|NON_POSITIVE_PAYMENT"
    )
    assert reasons_by_key[("raw.order_reviews", "rev_bad|ord_bad")] == "PARENT_ORDER_QUARANTINED"
    geo_reasons = [reason for src, _, reason in quarantine if src == "raw.geolocation"]
    assert geo_reasons == ["OUTSIDE_BRAZIL_BBOX", "OUTSIDE_BRAZIL_BBOX"]


def test_incremental_delete_insert_preserves_batch1_load_ids(tmp_path: Path) -> None:
    batch1_dir = tmp_path / "batch1"
    batch1_dir.mkdir()
    _write_csvs(batch1_dir, _base_csvs())

    db_path = tmp_path / "olist.duckdb"
    target_dir = tmp_path / "target"
    load_olist_raw(source_dir=batch1_dir, db_path=db_path)

    res1 = _run_dbt_build(db_path=db_path, target_dir=target_dir)
    assert res1.returncode == 0, f"batch1 dbt build failed:\n{res1.stdout}\n{res1.stderr}"

    with duckdb.connect(str(db_path), read_only=True) as con:
        b1_order_load_id = con.execute(
            "SELECT _dlt_load_id FROM clean.clean_orders WHERE order_id = 'ord_1'"
        ).fetchone()[0]
        b1_item_load_ids = dict(
            con.execute(
                "SELECT order_item_id, _dlt_load_id FROM clean.clean_order_items "
                "WHERE order_id = 'ord_1'"
            ).fetchall()
        )

    batch2_dir = tmp_path / "batch2"
    batch2_dir.mkdir()
    batch2_csvs = {
        "orders": (
            '"order_id","customer_id","order_status","order_purchase_timestamp",'
            '"order_approved_at","order_delivered_carrier_date",'
            '"order_delivered_customer_date","order_estimated_delivery_date"\n'
            '"ord_2","cust_1","delivered","2017-11-01 10:00:00",'
            '"2017-11-01 10:15:00","2017-11-02 10:00:00",'
            '"2017-11-05 15:00:00","2017-11-15 00:00:00"\n'
        ),
        "order_items": (
            '"order_id","order_item_id","product_id","seller_id",'
            '"shipping_limit_date","price","freight_value"\n'
            '"ord_2",1,"prod_1","sell_1","2017-11-03 10:00:00",40.00,10.00\n'
        ),
        "products": _base_csvs()["products"],
        "customers": _base_csvs()["customers"],
        "category_translation": _base_csvs()["category_translation"],
        "geolocation": _base_csvs()["geolocation"],
        # Add a new payment row to ord_1 AND a payment row for ord_2
        "order_payments": (
            '"order_id","payment_sequential","payment_type",'
            '"payment_installments","payment_value"\n'
            '"ord_1",4,"credit_card",1,10.00\n'
            '"ord_2",1,"credit_card",1,50.00\n'
        ),
        "order_reviews": (
            '"review_id","order_id","review_score","review_comment_title",'
            '"review_comment_message","review_creation_date","review_answer_timestamp"\n'
            '"rev_3","ord_2",5,"Top","Excelente","2017-11-06 00:00:00","2017-11-06 10:00:00"\n'
        ),
        "sellers": _base_csvs()["sellers"],
    }
    _write_csvs(batch2_dir, batch2_csvs)
    load_olist_raw(source_dir=batch2_dir, db_path=db_path)

    res2 = _run_dbt_build(db_path=db_path, target_dir=target_dir)
    assert res2.returncode == 0, f"batch2 dbt build failed:\n{res2.stdout}\n{res2.stderr}"

    with duckdb.connect(str(db_path), read_only=True) as con:
        orders_loads = dict(
            con.execute(
                "SELECT order_id, _dlt_load_id FROM clean.clean_orders ORDER BY order_id"
            ).fetchall()
        )
        items_loads = dict(
            con.execute(
                "SELECT order_id || '|' || order_item_id, _dlt_load_id "
                "FROM clean.clean_order_items ORDER BY 1"
            ).fetchall()
        )
        enriched = con.execute(
            "SELECT order_id, order_item_id, order_total_payment_value, "
            "order_payment_count, _dlt_load_id "
            "FROM clean.clean_order_items_enriched ORDER BY order_id, order_item_id"
        ).fetchall()

    assert orders_loads["ord_1"] == b1_order_load_id
    assert orders_loads["ord_2"] != b1_order_load_id
    assert items_loads["ord_1|1"] == b1_item_load_ids[1]
    assert items_loads["ord_1|2"] == b1_item_load_ids[2]
    assert items_loads["ord_2|1"] == orders_loads["ord_2"]

    # ord_1 enriched rows refreshed with new payment total (97.69 + 10.00 = 107.69)
    # while preserving clean_order_items._dlt_load_id
    assert enriched == [
        ("ord_1", 1, Decimal("107.69"), 4, b1_item_load_ids[1]),
        ("ord_1", 2, Decimal("107.69"), 4, b1_item_load_ids[2]),
        ("ord_2", 1, Decimal("50.00"), 1, orders_loads["ord_2"]),
    ]
