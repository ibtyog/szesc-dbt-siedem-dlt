from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Literal

import dlt
import duckdb
import pyarrow as pa
import pyarrow.csv as pacsv

UTF8_BOM = b"\xef\xbb\xbf"


@dataclass(frozen=True)
class TableSpec:
    filename: str
    write_disposition: Literal["merge", "replace"]
    primary_key: str | tuple[str, ...] | None
    string_columns: tuple[str, ...]


TABLE_SPECS: dict[str, TableSpec] = {
    "orders": TableSpec(
        filename="olist_orders_dataset.csv",
        write_disposition="merge",
        primary_key="order_id",
        string_columns=("order_id", "customer_id", "order_status"),
    ),
    "order_items": TableSpec(
        filename="olist_order_items_dataset.csv",
        write_disposition="merge",
        primary_key=("order_id", "order_item_id"),
        string_columns=("order_id", "product_id", "seller_id"),
    ),
    "products": TableSpec(
        filename="olist_products_dataset.csv",
        write_disposition="merge",
        primary_key="product_id",
        string_columns=("product_id", "product_category_name"),
    ),
    "customers": TableSpec(
        filename="olist_customers_dataset.csv",
        write_disposition="merge",
        primary_key="customer_id",
        string_columns=(
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        ),
    ),
    "category_translation": TableSpec(
        filename="product_category_name_translation.csv",
        write_disposition="merge",
        primary_key="product_category_name",
        string_columns=("product_category_name", "product_category_name_english"),
    ),
    "geolocation": TableSpec(
        filename="olist_geolocation_dataset.csv",
        write_disposition="replace",
        primary_key=None,
        string_columns=(
            "geolocation_zip_code_prefix",
            "geolocation_city",
            "geolocation_state",
        ),
    ),
    "order_payments": TableSpec(
        filename="olist_order_payments_dataset.csv",
        write_disposition="merge",
        primary_key=("order_id", "payment_sequential"),
        string_columns=("order_id", "payment_type"),
    ),
    "order_reviews": TableSpec(
        filename="olist_order_reviews_dataset.csv",
        write_disposition="merge",
        primary_key=("review_id", "order_id"),
        string_columns=(
            "review_id",
            "order_id",
            "review_comment_title",
            "review_comment_message",
        ),
    ),
    "sellers": TableSpec(
        filename="olist_sellers_dataset.csv",
        write_disposition="merge",
        primary_key="seller_id",
        string_columns=(
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        ),
    ),
}


def _read_csv_arrow(csv_path: Path, spec: TableSpec) -> pa.Table:
    parse_options = pacsv.ParseOptions(newlines_in_values=True)
    convert_options = pacsv.ConvertOptions(
        column_types={col: pa.string() for col in spec.string_columns},
        strings_can_be_null=True,
        null_values=[""],
    )
    with csv_path.open("rb") as fh:
        prefix = fh.read(len(UTF8_BOM))
        if prefix != UTF8_BOM:
            fh.seek(0)
        return pacsv.read_csv(
            fh,
            parse_options=parse_options,
            convert_options=convert_options,
        )


def _make_resource(table_name: str, csv_path: Path, spec: TableSpec):
    pk: str | list[str] | None
    if isinstance(spec.primary_key, tuple):
        pk = list(spec.primary_key)
    else:
        pk = spec.primary_key

    @dlt.resource(
        name=table_name,
        table_name=table_name,
        write_disposition=spec.write_disposition,
        primary_key=pk,
    )
    def _resource() -> Iterator[pa.Table]:
        yield _read_csv_arrow(csv_path, spec)

    return _resource


def load_olist_raw(
    source_dir: Path,
    db_path: Path,
    tables: list[str] | None = None,
    pipeline_name: str = "olist_raw",
    pipelines_dir: Path | None = None,
) -> dict[str, int]:
    """Load selected Olist CSV files into DuckDB schema `raw` via dlt."""
    selected_tables = list(TABLE_SPECS.keys()) if tables is None else list(tables)
    unknown = [t for t in selected_tables if t not in TABLE_SPECS]
    if unknown:
        raise ValueError(f"Unknown table(s): {unknown}")

    resources = []
    for table_name in selected_tables:
        spec = TABLE_SPECS[table_name]
        csv_path = source_dir / spec.filename
        if not csv_path.is_file():
            raise FileNotFoundError(f"Missing CSV for '{table_name}': {csv_path}")
        resources.append(_make_resource(table_name, csv_path, spec))

    db_path.parent.mkdir(parents=True, exist_ok=True)
    resolved_pipelines_dir = (
        pipelines_dir
        if pipelines_dir is not None
        else db_path.parent / ".dlt" / "pipelines"
    )
    resolved_pipelines_dir.mkdir(parents=True, exist_ok=True)
    dlt.config["normalize.parquet_normalizer.add_dlt_load_id"] = True
    pipeline = dlt.pipeline(
        pipeline_name=pipeline_name,
        pipelines_dir=str(resolved_pipelines_dir),
        destination=dlt.destinations.duckdb(credentials=str(db_path)),
        dataset_name="raw",
    )
    pipeline.run(resources)

    counts: dict[str, int] = {}
    with duckdb.connect(str(db_path), read_only=True) as con:
        for table_name in selected_tables:
            row = con.execute(
                f'SELECT COUNT(*) FROM raw."{table_name}"'
            ).fetchone()
            counts[table_name] = int(row[0]) if row is not None else 0
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Load raw Olist CSV files into DuckDB schema `raw` using dlt."
    )
    parser.add_argument(
        "--source-dir",
        type=Path,
        default=Path("data/raw"),
        help="Directory containing raw Olist CSV files.",
    )
    parser.add_argument(
        "--db-path",
        type=Path,
        default=Path("data/olist.duckdb"),
        help="Target DuckDB database path.",
    )
    parser.add_argument(
        "--tables",
        nargs="+",
        default=None,
        choices=list(TABLE_SPECS.keys()),
        help="Optional subset of logical table names to load.",
    )
    args = parser.parse_args()

    counts = load_olist_raw(
        source_dir=args.source_dir,
        db_path=args.db_path,
        tables=args.tables,
    )
    for table_name, count in counts.items():
        print(f"raw.{table_name}: {count}")


if __name__ == "__main__":
    main()
