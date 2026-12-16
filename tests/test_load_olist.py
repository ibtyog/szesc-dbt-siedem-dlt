from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from pipelines.load_olist import TABLE_SPECS, load_olist_raw


def _write_all_synthetic_csvs(source_dir: Path) -> dict[str, int]:
    files_and_counts: dict[str, tuple[str, int]] = {
        "olist_orders_dataset.csv": (
            '"order_id","customer_id","order_status","order_purchase_timestamp",'
            '"order_approved_at","order_delivered_carrier_date",'
            '"order_delivered_customer_date","order_estimated_delivery_date"\n'
            '"ord_1","cust_1","delivered","2017-10-02 10:56:33",'
            '"2017-10-02 11:07:15","2017-10-04 19:55:00",'
            '"2017-10-10 21:25:13","2017-10-18 00:00:00"\n'
            '"ord_2","cust_2","shipped","2018-01-05 08:00:00",'
            '"2018-01-05 08:15:00","2018-01-06 10:00:00","","2018-01-20 00:00:00"\n',
            2,
        ),
        "olist_order_items_dataset.csv": (
            '"order_id","order_item_id","product_id","seller_id",'
            '"shipping_limit_date","price","freight_value"\n'
            '"ord_1",1,"prod_1","sell_1","2017-10-06 11:07:15",58.90,13.29\n'
            '"ord_1",2,"prod_2","sell_1","2017-10-06 11:07:15",20.00,5.50\n',
            2,
        ),
        "olist_products_dataset.csv": (
            '"product_id","product_category_name","product_name_lenght",'
            '"product_description_lenght","product_photos_qty","product_weight_g",'
            '"product_length_cm","product_height_cm","product_width_cm"\n'
            '"prod_1","perfumaria",40,287,1,225,16,10,14\n'
            '"prod_2","",0,0,0,100,10,10,10\n',
            2,
        ),
        "olist_customers_dataset.csv": (
            '"customer_id","customer_unique_id","customer_zip_code_prefix",'
            '"customer_city","customer_state"\n'
            '"cust_1","uniq_1","01037","sao paulo","SP"\n'
            '"cust_2","uniq_2","14409","franca","SP"\n',
            2,
        ),
        "product_category_name_translation.csv": (
            "\ufeffproduct_category_name,product_category_name_english\r\n"
            "perfumaria,perfumery\r\n"
            "beleza_saude,health_beauty\r\n",
            2,
        ),
        "olist_geolocation_dataset.csv": (
            '"geolocation_zip_code_prefix","geolocation_lat","geolocation_lng",'
            '"geolocation_city","geolocation_state"\n'
            '"01037",-23.545621,-46.639292,"sao paulo","SP"\n'
            '"01037",-23.545621,-46.639292,"sao paulo","SP"\n'
            '"14409",-20.538600,-47.400800,"franca","SP"\n',
            3,
        ),
        "olist_order_payments_dataset.csv": (
            '"order_id","payment_sequential","payment_type",'
            '"payment_installments","payment_value"\n'
            '"ord_1",1,"credit_card",2,45.00\n'
            '"ord_1",2,"voucher",1,52.69\n',
            2,
        ),
        "olist_order_reviews_dataset.csv": (
            '"review_id","order_id","review_score","review_comment_title",'
            '"review_comment_message","review_creation_date","review_answer_timestamp"\r\n'
            '"rev_1","ord_1",5,"Great","First line\nSecond line",'
            '"2017-10-11 00:00:00","2017-10-11 12:00:00"\r\n'
            '"rev_2","ord_2",4,,,"2018-01-10 00:00:00","2018-01-10 15:00:00"\r\n',
            2,
        ),
        "olist_sellers_dataset.csv": (
            '"seller_id","seller_zip_code_prefix","seller_city","seller_state"\n'
            '"sell_1","01037","sao paulo","SP"\n',
            1,
        ),
    }

    expected_by_table: dict[str, int] = {}
    for table_name, spec in TABLE_SPECS.items():
        content, count = files_and_counts[spec.filename]
        (source_dir / spec.filename).write_bytes(content.encode("utf-8"))
        expected_by_table[table_name] = count
    return expected_by_table


def test_load_strips_utf8_bom_on_category_translation(tmp_path: Path) -> None:
    csv_path = tmp_path / "product_category_name_translation.csv"
    csv_path.write_bytes(
        (
            "\ufeffproduct_category_name,product_category_name_english\r\n"
            "beleza_saude,health_beauty\r\n"
            "informatica_acessorios,computers_accessories\r\n"
        ).encode("utf-8")
    )
    db_path = tmp_path / "olist.duckdb"

    counts = load_olist_raw(
        source_dir=tmp_path,
        db_path=db_path,
        tables=["category_translation"],
    )

    assert counts == {"category_translation": 2}
    with duckdb.connect(str(db_path), read_only=True) as con:
        columns = [
            row[0]
            for row in con.execute("DESCRIBE raw.category_translation").fetchall()
        ]
        row_count = con.execute(
            "SELECT COUNT(*) FROM raw.category_translation"
        ).fetchone()[0]

    assert "product_category_name" in columns
    assert not any(col.startswith("\ufeff") for col in columns)
    assert row_count == 2


def test_load_preserves_zip_code_leading_zeros(tmp_path: Path) -> None:
    (tmp_path / "olist_customers_dataset.csv").write_text(
        '"customer_id","customer_unique_id","customer_zip_code_prefix",'
        '"customer_city","customer_state"\n'
        '"c1","u1","01037","sao paulo","SP"\n',
        encoding="utf-8",
    )
    (tmp_path / "olist_sellers_dataset.csv").write_text(
        '"seller_id","seller_zip_code_prefix","seller_city","seller_state"\n'
        '"s1","01037","sao paulo","SP"\n',
        encoding="utf-8",
    )
    (tmp_path / "olist_geolocation_dataset.csv").write_text(
        '"geolocation_zip_code_prefix","geolocation_lat","geolocation_lng",'
        '"geolocation_city","geolocation_state"\n'
        '"01037",-23.545621,-46.639292,"sao paulo","SP"\n',
        encoding="utf-8",
    )
    db_path = tmp_path / "olist.duckdb"

    counts = load_olist_raw(
        source_dir=tmp_path,
        db_path=db_path,
        tables=["customers", "sellers", "geolocation"],
    )

    assert counts == {"customers": 1, "sellers": 1, "geolocation": 1}

    table_zip_cols = [
        ("customers", "customer_zip_code_prefix"),
        ("sellers", "seller_zip_code_prefix"),
        ("geolocation", "geolocation_zip_code_prefix"),
    ]
    with duckdb.connect(str(db_path), read_only=True) as con:
        for table_name, zip_col in table_zip_cols:
            col_types = {
                row[0]: row[1]
                for row in con.execute(f"DESCRIBE raw.{table_name}").fetchall()
            }
            assert col_types[zip_col] == "VARCHAR"
            val = con.execute(f"SELECT {zip_col} FROM raw.{table_name}").fetchone()[0]
            assert val == "01037"


def test_load_handles_multiline_quoted_reviews(tmp_path: Path) -> None:
    csv_path = tmp_path / "olist_order_reviews_dataset.csv"
    csv_path.write_bytes(
        (
            '"review_id","order_id","review_score","review_comment_title",'
            '"review_comment_message","review_creation_date","review_answer_timestamp"\r\n'
            '"rev_1","ord_1",5,"Bom","Linha 1\nLinha 2",'
            '"2018-01-18 00:00:00","2018-01-18 21:46:59"\r\n'
            '"rev_2","ord_2",4,,,"2018-01-19 00:00:00","2018-01-19 10:00:00"\r\n'
        ).encode("utf-8")
    )
    db_path = tmp_path / "olist.duckdb"

    counts = load_olist_raw(
        source_dir=tmp_path,
        db_path=db_path,
        tables=["order_reviews"],
    )

    assert counts == {"order_reviews": 2}
    with duckdb.connect(str(db_path), read_only=True) as con:
        rows = con.execute(
            "SELECT review_id, review_comment_message "
            "FROM raw.order_reviews ORDER BY review_id"
        ).fetchall()

    assert rows == [("rev_1", "Linha 1\nLinha 2"), ("rev_2", None)]


def test_load_merge_and_geolocation_replace_are_idempotent(tmp_path: Path) -> None:
    expected = _write_all_synthetic_csvs(tmp_path)
    db_path = tmp_path / "olist.duckdb"

    first_counts = load_olist_raw(
        source_dir=tmp_path,
        db_path=db_path,
    )
    second_counts = load_olist_raw(
        source_dir=tmp_path,
        db_path=db_path,
    )

    assert first_counts == expected
    assert second_counts == expected
    assert second_counts["geolocation"] == 3

    with duckdb.connect(str(db_path), read_only=True) as con:
        for table_name, expected_count in expected.items():
            actual = con.execute(f"SELECT COUNT(*) FROM raw.{table_name}").fetchone()[0]
            assert actual == expected_count


def test_load_isolates_pipeline_state_per_db_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_default_dlt_dir = tmp_path / "default_dlt_data"
    monkeypatch.setenv("DLT_DATA_DIR", str(fake_default_dlt_dir))

    source_dir = tmp_path / "csvs"
    source_dir.mkdir()
    (source_dir / "product_category_name_translation.csv").write_text(
        "product_category_name,product_category_name_english\n"
        "beleza_saude,health_beauty\n",
        encoding="utf-8",
    )

    db_a = tmp_path / "run_a" / "olist.duckdb"
    db_b = tmp_path / "run_b" / "olist.duckdb"

    assert load_olist_raw(
        source_dir=source_dir,
        db_path=db_a,
        tables=["category_translation"],
    ) == {"category_translation": 1}
    assert load_olist_raw(
        source_dir=source_dir,
        db_path=db_b,
        tables=["category_translation"],
    ) == {"category_translation": 1}

    assert (db_a.parent / ".dlt" / "pipelines" / "olist_raw").is_dir()
    assert (db_b.parent / ".dlt" / "pipelines" / "olist_raw").is_dir()
    assert not fake_default_dlt_dir.exists()

    custom_pipelines_dir = tmp_path / "custom_pipelines"
    db_c = tmp_path / "run_c" / "olist.duckdb"
    assert load_olist_raw(
        source_dir=source_dir,
        db_path=db_c,
        tables=["category_translation"],
        pipelines_dir=custom_pipelines_dir,
    ) == {"category_translation": 1}
    assert (custom_pipelines_dir / "olist_raw").is_dir()
    assert not (db_c.parent / ".dlt").exists()
    assert not fake_default_dlt_dir.exists()


def test_load_adds_per_row_dlt_load_id_and_preserves_batch1_ids_on_merge(
    tmp_path: Path,
) -> None:
    batch1_dir = tmp_path / "batch1"
    batch2_dir = tmp_path / "batch2"
    batch1_dir.mkdir()
    batch2_dir.mkdir()

    orders_header = (
        '"order_id","customer_id","order_status","order_purchase_timestamp",'
        '"order_approved_at","order_delivered_carrier_date",'
        '"order_delivered_customer_date","order_estimated_delivery_date"\n'
    )
    (batch1_dir / "olist_orders_dataset.csv").write_text(
        orders_header
        + '"ord_1","cust_1","delivered","2017-10-02 10:56:33",'
        + '"2017-10-02 11:07:15","2017-10-04 19:55:00",'
        + '"2017-10-10 21:25:13","2017-10-18 00:00:00"\n',
        encoding="utf-8",
    )
    (batch2_dir / "olist_orders_dataset.csv").write_text(
        orders_header
        + '"ord_2","cust_2","delivered","2018-02-05 08:00:00",'
        + '"2018-02-05 08:15:00","2018-02-06 10:00:00",'
        + '"2018-02-10 12:00:00","2018-02-20 00:00:00"\n',
        encoding="utf-8",
    )

    db_path = tmp_path / "olist.duckdb"
    assert load_olist_raw(source_dir=batch1_dir, db_path=db_path, tables=["orders"]) == {
        "orders": 1
    }
    with duckdb.connect(str(db_path), read_only=True) as con:
        cols = [row[0] for row in con.execute("DESCRIBE raw.orders").fetchall()]
        assert "_dlt_load_id" in cols
        batch1_load_id = con.execute(
            "SELECT _dlt_load_id FROM raw.orders WHERE order_id = 'ord_1'"
        ).fetchone()[0]
        assert batch1_load_id is not None

    assert load_olist_raw(source_dir=batch2_dir, db_path=db_path, tables=["orders"]) == {
        "orders": 2
    }
    with duckdb.connect(str(db_path), read_only=True) as con:
        rows = dict(
            con.execute(
                "SELECT order_id, _dlt_load_id FROM raw.orders ORDER BY order_id"
            ).fetchall()
        )
    assert rows["ord_1"] == batch1_load_id
    assert rows["ord_2"] is not None
    assert rows["ord_2"] != batch1_load_id
