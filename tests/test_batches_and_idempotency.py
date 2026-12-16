from __future__ import annotations

import csv
import copy
import os
from pathlib import Path
import subprocess

import pytest

from pipelines.load_olist import TABLE_SPECS, load_olist_raw
from pipelines.split_batches import split_into_batches
from pipelines.verify_pipeline import assert_idempotent, collect_metrics

REPO_ROOT = Path(__file__).resolve().parent.parent
DBT_PROJECT_DIR = REPO_ROOT / "dbt_project"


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


def _write_synthetic_raw(raw_dir: Path) -> None:
    raw_dir.mkdir(parents=True, exist_ok=True)
    files = {
        "olist_orders_dataset.csv": (
            '"order_id","customer_id","order_status","order_purchase_timestamp",'
            '"order_approved_at","order_delivered_carrier_date",'
            '"order_delivered_customer_date","order_estimated_delivery_date"\n'
            '"ord_b1_a","cust_b1_a","delivered","2017-10-02 10:56:33",'
            '"2017-10-02 11:07:15","2017-10-04 19:55:00",'
            '"2017-10-10 21:25:13","2017-10-18 00:00:00"\n'
            '"ord_b1_edge","cust_b1_edge","delivered","2017-12-31 23:59:59",'
            '"2018-01-01 00:10:00","2018-01-02 10:00:00",'
            '"2018-01-05 15:00:00","2018-01-20 00:00:00"\n'
            '"ord_b2_edge","cust_b2_edge","delivered","2018-01-01 00:00:00",'
            '"2018-01-01 00:15:00","2018-01-02 11:00:00",'
            '"2018-01-06 16:00:00","2018-01-22 00:00:00"\n'
            '"ord_b2_bad","cust_b2_bad","delivered","2018-02-15 12:00:00",'
            '"2018-02-15 12:15:00","2018-02-16 10:00:00","","2018-03-01 00:00:00"\n'
        ),
        "olist_order_items_dataset.csv": (
            '"order_id","order_item_id","product_id","seller_id",'
            '"shipping_limit_date","price","freight_value"\n'
            '"ord_b1_a",1,"prod_1","sell_1","2017-10-06 11:07:15",58.90,13.29\n'
            '"ord_b1_edge",1,"prod_2","sell_1","2018-01-04 10:00:00",20.00,5.50\n'
            '"ord_b2_edge",1,"prod_1","sell_1","2018-01-04 12:00:00",100.00,15.00\n'
            '"ord_b2_bad",1,"prod_1","sell_1","2018-02-18 12:00:00",40.00,8.00\n'
        ),
        "olist_order_payments_dataset.csv": (
            '"order_id","payment_sequential","payment_type",'
            '"payment_installments","payment_value"\n'
            '"ord_b1_a",1,"credit_card",2,72.19\n'
            '"ord_b1_edge",1,"boleto",1,25.50\n'
            '"ord_b2_edge",1,"credit_card",1,100.00\n'
            '"ord_b2_edge",2,"voucher",1,15.00\n'
            '"ord_b2_bad",1,"credit_card",1,48.00\n'
        ),
        "olist_order_reviews_dataset.csv": (
            '"review_id","order_id","review_score","review_comment_title",'
            '"review_comment_message","review_creation_date","review_answer_timestamp"\r\n'
            '"rev_b1_a","ord_b1_a",5,"Bom","Linha 1\nLinha 2",'
            '"2017-10-11 00:00:00","2017-10-11 12:00:00"\r\n'
            '"rev_b1_edge","ord_b1_edge",4,"Ok","Certo",'
            '"2018-01-06 00:00:00","2018-01-06 10:00:00"\r\n'
            '"rev_b2_edge","ord_b2_edge",5,"Top","Excelente",'
            '"2018-01-07 00:00:00","2018-01-07 11:00:00"\r\n'
            '"rev_b2_bad","ord_b2_bad",1,"Ruim","Sem entrega",'
            '"2018-03-02 00:00:00","2018-03-02 10:00:00"\r\n'
        ),
        "olist_customers_dataset.csv": (
            '"customer_id","customer_unique_id","customer_zip_code_prefix",'
            '"customer_city","customer_state"\n'
            '"cust_b1_a","uniq_1","01037","sao paulo","SP"\n'
            '"cust_b1_edge","uniq_2","01037","sao paulo","SP"\n'
            '"cust_b2_edge","uniq_3","14409","franca","SP"\n'
            '"cust_b2_bad","uniq_4","14409","franca","SP"\n'
        ),
        "olist_products_dataset.csv": (
            '"product_id","product_category_name","product_name_lenght",'
            '"product_description_lenght","product_photos_qty","product_weight_g",'
            '"product_length_cm","product_height_cm","product_width_cm"\n'
            '"prod_1","perfumaria",40,287,1,225,16,10,14\n'
            '"prod_2","",0,0,0,100,10,10,10\n'
        ),
        "olist_sellers_dataset.csv": (
            '"seller_id","seller_zip_code_prefix","seller_city","seller_state"\n'
            '"sell_1","01037","sao paulo","SP"\n'
        ),
        "product_category_name_translation.csv": (
            "\ufeffproduct_category_name,product_category_name_english\r\n"
            "perfumaria,perfumery\r\n"
        ),
        "olist_geolocation_dataset.csv": (
            '"geolocation_zip_code_prefix","geolocation_lat","geolocation_lng",'
            '"geolocation_city","geolocation_state"\n'
            '"01037",-23.545621,-46.639292,"sao paulo","SP"\n'
            '"14409",-20.538600,-47.400800,"franca","SP"\n'
        ),
    }
    for filename, content in files.items():
        (raw_dir / filename).write_bytes(content.encode("utf-8"))


def _read_csv_rows(csv_path: Path) -> list[dict[str, str]]:
    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        return list(csv.DictReader(fh))


def test_split_batches_partitions_by_cutoff_without_row_loss(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    batches_dir = tmp_path / "batches"
    _write_synthetic_raw(raw_dir)

    summary = split_into_batches(
        raw_dir=raw_dir,
        batches_dir=batches_dir,
        cutoff_date="2018-01-01",
    )

    assert summary["orders"] == {"raw": 4, "batch_1": 2, "batch_2": 2}
    assert summary["order_items"] == {"raw": 4, "batch_1": 2, "batch_2": 2}
    assert summary["order_payments"] == {"raw": 5, "batch_1": 2, "batch_2": 3}
    assert summary["order_reviews"] == {"raw": 4, "batch_1": 2, "batch_2": 2}
    assert summary["customers"] == {"raw": 4, "batch_1": 2, "batch_2": 2}

    for table_name, counts in summary.items():
        if table_name in {"orders", "order_items", "order_payments", "order_reviews", "customers"}:
            assert counts["batch_1"] + counts["batch_2"] == counts["raw"]

    b1_dir = batches_dir / "batch_1"
    b2_dir = batches_dir / "batch_2"

    b1_orders = _read_csv_rows(b1_dir / "olist_orders_dataset.csv")
    b2_orders = _read_csv_rows(b2_dir / "olist_orders_dataset.csv")
    assert [r["order_id"] for r in b1_orders] == ["ord_b1_a", "ord_b1_edge"]
    assert [r["order_id"] for r in b2_orders] == ["ord_b2_edge", "ord_b2_bad"]

    b1_items = _read_csv_rows(b1_dir / "olist_order_items_dataset.csv")
    b2_items = _read_csv_rows(b2_dir / "olist_order_items_dataset.csv")
    assert {r["order_id"] for r in b1_items} == {"ord_b1_a", "ord_b1_edge"}
    assert {r["order_id"] for r in b2_items} == {"ord_b2_edge", "ord_b2_bad"}

    b1_payments = _read_csv_rows(b1_dir / "olist_order_payments_dataset.csv")
    b2_payments = _read_csv_rows(b2_dir / "olist_order_payments_dataset.csv")
    assert len(b1_payments) == 2
    assert len(b2_payments) == 3

    b1_reviews = _read_csv_rows(b1_dir / "olist_order_reviews_dataset.csv")
    assert b1_reviews[0]["review_comment_message"] == "Linha 1\nLinha 2"

    b1_customers = _read_csv_rows(b1_dir / "olist_customers_dataset.csv")
    assert b1_customers[0]["customer_zip_code_prefix"] == "01037"

    for ref_table in ("products", "sellers", "category_translation", "geolocation"):
        filename = TABLE_SPECS[ref_table].filename
        assert (b1_dir / filename).read_bytes() == (raw_dir / filename).read_bytes()
        assert (b2_dir / filename).read_bytes() == (raw_dir / filename).read_bytes()

    # Negative check: unparseable / NULL purchase timestamp raises ValueError
    bad_raw = tmp_path / "bad_raw"
    _write_synthetic_raw(bad_raw)
    orders_path = bad_raw / "olist_orders_dataset.csv"
    orders_path.write_text(
        orders_path.read_text(encoding="utf-8")
        + '"ord_null","cust_b1_a","created","","","",'
        '"","2018-01-10 00:00:00"\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="order_purchase_timestamp"):
        split_into_batches(raw_dir=bad_raw, batches_dir=tmp_path / "bad_batches")


def test_batch2_rerun_is_strictly_idempotent(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    batches_dir = tmp_path / "batches"
    _write_synthetic_raw(raw_dir)
    split_into_batches(raw_dir=raw_dir, batches_dir=batches_dir, cutoff_date="2018-01-01")

    # 1. Single-shot full load baseline
    full_db = tmp_path / "full" / "olist.duckdb"
    load_olist_raw(source_dir=raw_dir, db_path=full_db)
    res_full = _run_dbt_build(db_path=full_db, target_dir=tmp_path / "target_full")
    assert res_full.returncode == 0, f"full dbt build failed:\n{res_full.stdout}\n{res_full.stderr}"
    full_metrics = collect_metrics(full_db)

    # 2. Batch 1 load -> dbt build
    batch_db = tmp_path / "incremental" / "olist.duckdb"
    target_dir = tmp_path / "target_inc"
    load_olist_raw(source_dir=batches_dir / "batch_1", db_path=batch_db)
    res1 = _run_dbt_build(db_path=batch_db, target_dir=target_dir)
    assert res1.returncode == 0, f"batch1 dbt build failed:\n{res1.stdout}\n{res1.stderr}"
    m1 = collect_metrics(batch_db)

    assert m1["raw_counts"]["orders"] == 2
    assert m1["clean_counts"]["clean_orders"] == 2
    assert len(m1["load_lineage"]["clean_orders_by_load_id"]) == 1
    b1_load_id = m1["load_lineage"]["clean_orders_by_load_id"][0]["load_id"]

    # 3. Batch 2 load -> dbt build
    load_olist_raw(source_dir=batches_dir / "batch_2", db_path=batch_db)
    res2 = _run_dbt_build(db_path=batch_db, target_dir=target_dir)
    assert res2.returncode == 0, f"batch2 dbt build failed:\n{res2.stdout}\n{res2.stderr}"
    m2 = collect_metrics(batch_db)

    # Combined batch 1 + batch 2 must equal single-shot full load
    assert_idempotent(full_metrics, m2)
    assert m2["raw_counts"]["orders"] == 4
    assert m2["clean_counts"]["clean_orders"] == 3
    assert m2["quarantine_total"] == 4  # ord_b2_bad + its item, payment, review

    # Batch 1 rows in clean_orders retained their original _dlt_load_id while batch 2 added a 2nd
    lineage_b2 = m2["load_lineage"]["clean_orders_by_load_id"]
    assert len(lineage_b2) == 2
    assert lineage_b2[0]["load_id"] == b1_load_id
    assert lineage_b2[0]["row_count"] == 2
    assert lineage_b2[1]["load_id"] != b1_load_id
    assert lineage_b2[1]["row_count"] == 1

    # 4. Re-run Batch 2 -> dbt build -> strict idempotency check
    load_olist_raw(source_dir=batches_dir / "batch_2", db_path=batch_db)
    res3 = _run_dbt_build(db_path=batch_db, target_dir=target_dir)
    assert res3.returncode == 0, f"batch2 rerun dbt build failed:\n{res3.stdout}\n{res3.stderr}"
    m3 = collect_metrics(batch_db)

    assert_idempotent(m2, m3)

    # Verify assert_idempotent catches diffs cleanly
    mutated = copy.deepcopy(m3)
    mutated["clean_counts"]["clean_orders"] += 1
    with pytest.raises(AssertionError, match="clean_orders"):
        assert_idempotent(m2, mutated)
