from __future__ import annotations

import argparse
import csv
from datetime import datetime
from pathlib import Path
import shutil

from pipelines.load_olist import TABLE_SPECS

SPLIT_TABLES: dict[str, str] = {
    "order_items": "order_id",
    "order_payments": "order_id",
    "order_reviews": "order_id",
    "customers": "customer_id",
}

REFERENCE_TABLES: tuple[str, ...] = (
    "products",
    "sellers",
    "category_translation",
    "geolocation",
)


def _count_csv_rows(csv_path: Path) -> int:
    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh)
        header = next(reader, None)
        if header is None:
            return 0
        return sum(1 for _ in reader)


def _split_orders(
    raw_orders_path: Path,
    b1_orders_path: Path,
    b2_orders_path: Path,
    cutoff_dt: datetime,
) -> tuple[dict[str, int], set[str], set[str], set[str], set[str]]:
    b1_orders: set[str] = set()
    b2_orders: set[str] = set()
    b1_customers: set[str] = set()
    b2_customers: set[str] = set()

    raw_count = 0
    b1_count = 0
    b2_count = 0

    with (
        raw_orders_path.open("r", encoding="utf-8-sig", newline="") as src_fh,
        b1_orders_path.open("w", encoding="utf-8", newline="") as b1_fh,
        b2_orders_path.open("w", encoding="utf-8", newline="") as b2_fh,
    ):
        reader = csv.reader(src_fh)
        header = next(reader, None)
        if header is None:
            raise ValueError(f"Empty orders CSV: {raw_orders_path}")

        try:
            order_id_idx = header.index("order_id")
            customer_id_idx = header.index("customer_id")
            ts_idx = header.index("order_purchase_timestamp")
        except ValueError as exc:
            raise ValueError(f"Missing required column in {raw_orders_path}: {exc}") from exc

        b1_writer = csv.writer(b1_fh, quoting=csv.QUOTE_MINIMAL)
        b2_writer = csv.writer(b2_fh, quoting=csv.QUOTE_MINIMAL)
        b1_writer.writerow(header)
        b2_writer.writerow(header)

        for row in reader:
            raw_count += 1
            order_id = row[order_id_idx]
            customer_id = row[customer_id_idx]
            raw_ts = row[ts_idx].strip() if row[ts_idx] is not None else ""
            if not raw_ts:
                raise ValueError(
                    f"NULL or empty order_purchase_timestamp at row {raw_count} "
                    f"(order_id={order_id!r})"
                )
            try:
                purchase_dt = datetime.fromisoformat(raw_ts)
            except ValueError as exc:
                raise ValueError(
                    f"Unparseable order_purchase_timestamp={raw_ts!r} at row {raw_count} "
                    f"(order_id={order_id!r})"
                ) from exc

            if purchase_dt < cutoff_dt:
                b1_writer.writerow(row)
                b1_orders.add(order_id)
                b1_customers.add(customer_id)
                b1_count += 1
            else:
                b2_writer.writerow(row)
                b2_orders.add(order_id)
                b2_customers.add(customer_id)
                b2_count += 1

    if b1_count + b2_count != raw_count:
        raise ValueError(
            f"Orders split mismatch: batch_1 ({b1_count}) + batch_2 ({b2_count}) != raw ({raw_count})"
        )

    return (
        {"raw": raw_count, "batch_1": b1_count, "batch_2": b2_count},
        b1_orders,
        b2_orders,
        b1_customers,
        b2_customers,
    )


def _partition_by_key(
    table_name: str,
    raw_path: Path,
    b1_path: Path,
    b2_path: Path,
    key_col: str,
    b1_keys: set[str],
    b2_keys: set[str],
) -> dict[str, int]:
    raw_count = 0
    b1_count = 0
    b2_count = 0

    with (
        raw_path.open("r", encoding="utf-8-sig", newline="") as src_fh,
        b1_path.open("w", encoding="utf-8", newline="") as b1_fh,
        b2_path.open("w", encoding="utf-8", newline="") as b2_fh,
    ):
        reader = csv.reader(src_fh)
        header = next(reader, None)
        if header is None:
            raise ValueError(f"Empty CSV for '{table_name}': {raw_path}")

        try:
            key_idx = header.index(key_col)
        except ValueError as exc:
            raise ValueError(
                f"Missing join column '{key_col}' in {raw_path}: {exc}"
            ) from exc

        b1_writer = csv.writer(b1_fh, quoting=csv.QUOTE_MINIMAL)
        b2_writer = csv.writer(b2_fh, quoting=csv.QUOTE_MINIMAL)
        b1_writer.writerow(header)
        b2_writer.writerow(header)

        for row in reader:
            raw_count += 1
            key_val = row[key_idx]
            in_b1 = key_val in b1_keys
            in_b2 = key_val in b2_keys
            if in_b1 and in_b2:
                raise ValueError(
                    f"Key {key_col}={key_val!r} in '{table_name}' spans both batch_1 and batch_2"
                )
            if in_b1:
                b1_writer.writerow(row)
                b1_count += 1
            elif in_b2:
                b2_writer.writerow(row)
                b2_count += 1

    if b1_count + b2_count != raw_count:
        raise ValueError(
            f"Split row-count mismatch for '{table_name}': "
            f"batch_1 ({b1_count}) + batch_2 ({b2_count}) != raw ({raw_count})"
        )

    return {"raw": raw_count, "batch_1": b1_count, "batch_2": b2_count}


def split_into_batches(
    raw_dir: Path,
    batches_dir: Path,
    cutoff_date: str = "2018-01-01",
) -> dict[str, dict[str, int]]:
    """Split raw Olist CSVs into batch_1 (< cutoff_date) and batch_2 (>= cutoff_date)."""
    try:
        cutoff_dt = datetime.fromisoformat(cutoff_date)
    except ValueError as exc:
        raise ValueError(f"Invalid cutoff_date={cutoff_date!r}: {exc}") from exc

    batch_1_dir = batches_dir / "batch_1"
    batch_2_dir = batches_dir / "batch_2"
    batch_1_dir.mkdir(parents=True, exist_ok=True)
    batch_2_dir.mkdir(parents=True, exist_ok=True)

    orders_filename = TABLE_SPECS["orders"].filename
    raw_orders_path = raw_dir / orders_filename
    if not raw_orders_path.is_file():
        raise FileNotFoundError(f"Missing orders CSV: {raw_orders_path}")

    summary: dict[str, dict[str, int]] = {}
    orders_counts, b1_orders, b2_orders, b1_customers, b2_customers = _split_orders(
        raw_orders_path=raw_orders_path,
        b1_orders_path=batch_1_dir / orders_filename,
        b2_orders_path=batch_2_dir / orders_filename,
        cutoff_dt=cutoff_dt,
    )
    summary["orders"] = orders_counts

    key_sets = {
        "order_id": (b1_orders, b2_orders),
        "customer_id": (b1_customers, b2_customers),
    }

    for table_name, key_col in SPLIT_TABLES.items():
        filename = TABLE_SPECS[table_name].filename
        raw_path = raw_dir / filename
        if not raw_path.is_file():
            raise FileNotFoundError(f"Missing CSV for '{table_name}': {raw_path}")
        b1_keys, b2_keys = key_sets[key_col]
        summary[table_name] = _partition_by_key(
            table_name=table_name,
            raw_path=raw_path,
            b1_path=batch_1_dir / filename,
            b2_path=batch_2_dir / filename,
            key_col=key_col,
            b1_keys=b1_keys,
            b2_keys=b2_keys,
        )

    for table_name in REFERENCE_TABLES:
        filename = TABLE_SPECS[table_name].filename
        raw_path = raw_dir / filename
        if not raw_path.is_file():
            raise FileNotFoundError(f"Missing reference CSV for '{table_name}': {raw_path}")
        shutil.copy2(raw_path, batch_1_dir / filename)
        shutil.copy2(raw_path, batch_2_dir / filename)
        row_count = _count_csv_rows(raw_path)
        summary[table_name] = {
            "raw": row_count,
            "batch_1": row_count,
            "batch_2": row_count,
        }

    return summary


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Split raw Olist CSV files into batch_1 and batch_2 by order_purchase_timestamp."
    )
    parser.add_argument(
        "--raw-dir",
        type=Path,
        default=Path("data/raw"),
        help="Directory containing full raw Olist CSV files.",
    )
    parser.add_argument(
        "--batches-dir",
        type=Path,
        default=Path("data/batches"),
        help="Output directory where batch_1/ and batch_2/ will be created.",
    )
    parser.add_argument(
        "--cutoff-date",
        type=str,
        default="2018-01-01",
        help="ISO cutoff timestamp/date separating batch_1 (< cutoff) from batch_2 (>= cutoff).",
    )
    args = parser.parse_args()

    summary = split_into_batches(
        raw_dir=args.raw_dir,
        batches_dir=args.batches_dir,
        cutoff_date=args.cutoff_date,
    )
    print(f"Split complete (cutoff={args.cutoff_date}) -> {args.batches_dir}")
    for table_name, counts in summary.items():
        mode = "copied" if table_name in REFERENCE_TABLES else "split"
        print(
            f"  {table_name:<22} [{mode:<6}] "
            f"raw={counts['raw']:>9,}  batch_1={counts['batch_1']:>9,}  batch_2={counts['batch_2']:>9,}"
        )


if __name__ == "__main__":
    main()
