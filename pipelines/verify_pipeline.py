from __future__ import annotations

import argparse
from decimal import Decimal
import json
from pathlib import Path
import sys
from typing import Any

import duckdb
from rich.console import Console
from rich.table import Table

from pipelines.load_olist import TABLE_SPECS

RAW_TABLES: tuple[str, ...] = tuple(TABLE_SPECS.keys())

CLEAN_TABLES: tuple[str, ...] = (
    "clean_orders",
    "clean_order_items",
    "clean_products",
    "clean_customers",
    "clean_sellers",
    "clean_order_payments",
    "clean_order_reviews",
    "clean_geolocation",
    "clean_order_items_enriched",
)

IDEMPOTENT_SECTIONS: tuple[str, ...] = (
    "raw_counts",
    "clean_counts",
    "quarantine_total",
    "quarantine_by_source_reason",
    "financial_sums",
)


def _fmt_decimal(value: Any) -> str:
    if value is None:
        return "0.00"
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    return f"{dec.quantize(Decimal('0.01')):.2f}"


def collect_metrics(db_path: Path) -> dict[str, Any]:
    """Collect row counts, quarantine breakdown, financial sums, and dlt load lineage."""
    if not db_path.is_file():
        raise FileNotFoundError(f"DuckDB file not found: {db_path}")

    with duckdb.connect(str(db_path), read_only=True) as con:
        raw_counts: dict[str, int] = {}
        for table in RAW_TABLES:
            row = con.execute(f'SELECT COUNT(*) FROM raw."{table}"').fetchone()
            raw_counts[table] = int(row[0]) if row is not None else 0

        clean_counts: dict[str, int] = {}
        for table in CLEAN_TABLES:
            row = con.execute(f'SELECT COUNT(*) FROM clean."{table}"').fetchone()
            clean_counts[table] = int(row[0]) if row is not None else 0

        geo_src_row = con.execute(
            "SELECT COALESCE(SUM(source_row_count), 0) FROM clean.clean_geolocation"
        ).fetchone()
        clean_counts["clean_geolocation_source_rows"] = (
            int(geo_src_row[0]) if geo_src_row is not None else 0
        )

        q_total_row = con.execute(
            "SELECT COUNT(*) FROM clean.quarantine_records"
        ).fetchone()
        quarantine_total = int(q_total_row[0]) if q_total_row is not None else 0

        q_breakdown_rows = con.execute(
            """
            SELECT source_table || '::' || rejection_reason AS bucket, COUNT(*) AS cnt
            FROM clean.quarantine_records
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()
        quarantine_by_source_reason = {
            str(bucket): int(cnt) for bucket, cnt in q_breakdown_rows
        }

        raw_item_sums = con.execute(
            """
            SELECT
                COALESCE(SUM(CAST(price AS DECIMAL(12, 2))), CAST(0 AS DECIMAL(12, 2))),
                COALESCE(SUM(CAST(freight_value AS DECIMAL(12, 2))), CAST(0 AS DECIMAL(12, 2)))
            FROM raw.order_items
            """
        ).fetchone()
        clean_item_sums = con.execute(
            """
            SELECT
                COALESCE(SUM(CAST(price AS DECIMAL(12, 2))), CAST(0 AS DECIMAL(12, 2))),
                COALESCE(SUM(CAST(freight_value AS DECIMAL(12, 2))), CAST(0 AS DECIMAL(12, 2)))
            FROM clean.clean_order_items
            """
        ).fetchone()
        quarantine_item_sums = con.execute(
            """
            SELECT
                COALESCE(SUM(COALESCE(CAST(raw_payload->>'price' AS DECIMAL(12, 2)), CAST(0 AS DECIMAL(12, 2)))), CAST(0 AS DECIMAL(12, 2))),
                COALESCE(SUM(COALESCE(CAST(raw_payload->>'freight_value' AS DECIMAL(12, 2)), CAST(0 AS DECIMAL(12, 2)))), CAST(0 AS DECIMAL(12, 2)))
            FROM clean.quarantine_records
            WHERE source_table = 'raw.order_items'
            """
        ).fetchone()

        raw_payment_sum = con.execute(
            "SELECT COALESCE(SUM(CAST(payment_value AS DECIMAL(12, 2))), CAST(0 AS DECIMAL(12, 2))) FROM raw.order_payments"
        ).fetchone()
        clean_payment_sum = con.execute(
            "SELECT COALESCE(SUM(CAST(payment_value AS DECIMAL(12, 2))), CAST(0 AS DECIMAL(12, 2))) FROM clean.clean_order_payments"
        ).fetchone()
        quarantine_payment_sum = con.execute(
            """
            SELECT COALESCE(SUM(COALESCE(CAST(raw_payload->>'payment_value' AS DECIMAL(12, 2)), CAST(0 AS DECIMAL(12, 2)))), CAST(0 AS DECIMAL(12, 2)))
            FROM clean.quarantine_records
            WHERE source_table = 'raw.order_payments'
            """
        ).fetchone()

        financial_sums = {
            "raw_price": _fmt_decimal(raw_item_sums[0]),
            "clean_price": _fmt_decimal(clean_item_sums[0]),
            "quarantine_price": _fmt_decimal(quarantine_item_sums[0]),
            "raw_freight": _fmt_decimal(raw_item_sums[1]),
            "clean_freight": _fmt_decimal(clean_item_sums[1]),
            "quarantine_freight": _fmt_decimal(quarantine_item_sums[1]),
            "raw_payment": _fmt_decimal(raw_payment_sum[0]),
            "clean_payment": _fmt_decimal(clean_payment_sum[0]),
            "quarantine_payment": _fmt_decimal(quarantine_payment_sum[0]),
        }

        dlt_loads_row = con.execute("SELECT COUNT(*) FROM raw._dlt_loads").fetchone()
        dlt_loads_count = int(dlt_loads_row[0]) if dlt_loads_row is not None else 0

        orders_lineage_rows = con.execute(
            """
            SELECT
                _dlt_load_id AS load_id,
                CAST(MIN(order_purchase_timestamp) AS VARCHAR) AS min_purchase_ts,
                CAST(MAX(order_purchase_timestamp) AS VARCHAR) AS max_purchase_ts,
                COUNT(*) AS row_count
            FROM clean.clean_orders
            GROUP BY _dlt_load_id
            ORDER BY MIN(order_purchase_timestamp), _dlt_load_id
            """
        ).fetchall()
        clean_orders_by_load_id = [
            {
                "load_id": str(load_id),
                "min_purchase_ts": str(min_ts) if min_ts is not None else None,
                "max_purchase_ts": str(max_ts) if max_ts is not None else None,
                "row_count": int(row_count),
            }
            for load_id, min_ts, max_ts, row_count in orders_lineage_rows
        ]

    return {
        "raw_counts": raw_counts,
        "clean_counts": clean_counts,
        "quarantine_total": quarantine_total,
        "quarantine_by_source_reason": quarantine_by_source_reason,
        "financial_sums": financial_sums,
        "load_lineage": {
            "dlt_loads_count": dlt_loads_count,
            "clean_orders_by_load_id": clean_orders_by_load_id,
        },
    }


def assert_idempotent(before: dict[str, Any], after: dict[str, Any]) -> None:
    """Assert exact equality of counts, quarantine breakdown, and financial sums."""
    diffs: list[str] = []

    for section in IDEMPOTENT_SECTIONS:
        b_val = before.get(section)
        a_val = after.get(section)
        if isinstance(b_val, dict) and isinstance(a_val, dict):
            for key in sorted(set(b_val.keys()) | set(a_val.keys())):
                if b_val.get(key) != a_val.get(key):
                    diffs.append(
                        f"{section}.{key}: before={b_val.get(key)!r} != after={a_val.get(key)!r}"
                    )
        elif b_val != a_val:
            diffs.append(f"{section}: before={b_val!r} != after={a_val!r}")

    if diffs:
        raise AssertionError("Idempotency check failed:\n" + "\n".join(diffs))


def _quarantine_count_for_table(metrics: dict[str, Any], raw_table: str) -> int:
    prefix = f"raw.{raw_table}::"
    return sum(
        cnt
        for key, cnt in metrics["quarantine_by_source_reason"].items()
        if key.startswith(prefix)
    )


def render_report(metrics: dict[str, Any], console: Console) -> None:
    """Render rich verification tables for live pipeline inspection."""
    counts_table = Table(title="Row Count Reconciliation (raw = clean + quarantine)")
    counts_table.add_column("Entity", style="cyan")
    counts_table.add_column("raw", justify="right")
    counts_table.add_column("clean", justify="right")
    counts_table.add_column("quarantine", justify="right")
    counts_table.add_column("clean + quar", justify="right")
    counts_table.add_column("diff", justify="right")

    raw_counts = metrics["raw_counts"]
    clean_counts = metrics["clean_counts"]

    entity_pairs = [
        ("orders", "clean_orders"),
        ("order_items", "clean_order_items"),
        ("products", "clean_products"),
        ("customers", "clean_customers"),
        ("sellers", "clean_sellers"),
        ("order_payments", "clean_order_payments"),
        ("order_reviews", "clean_order_reviews"),
        ("geolocation (source rows)", "clean_geolocation_source_rows"),
    ]
    for raw_key, clean_key in entity_pairs:
        raw_name = raw_key.split(" ")[0]
        r_cnt = raw_counts[raw_name]
        c_cnt = clean_counts[clean_key]
        q_cnt = _quarantine_count_for_table(metrics, raw_name)
        diff = r_cnt - (c_cnt + q_cnt)
        counts_table.add_row(
            raw_key,
            f"{r_cnt:,}",
            f"{c_cnt:,}",
            f"{q_cnt:,}",
            f"{c_cnt + q_cnt:,}",
            f"{diff:,}",
        )

    cat_q = _quarantine_count_for_table(metrics, "category_translation")
    counts_table.add_row(
        "category_translation",
        f"{raw_counts['category_translation']:,}",
        f"{raw_counts['category_translation'] - cat_q:,}",
        f"{cat_q:,}",
        f"{raw_counts['category_translation']:,}",
        "0",
    )
    counts_table.add_row(
        "clean_geolocation (deduped)",
        "-",
        f"{clean_counts['clean_geolocation']:,}",
        "-",
        "-",
        "-",
    )
    counts_table.add_row(
        "clean_order_items_enriched",
        "-",
        f"{clean_counts['clean_order_items_enriched']:,}",
        "-",
        "-",
        "-",
    )
    console.print(counts_table)

    q_table = Table(
        title=f"Quarantine Breakdown (Total: {metrics['quarantine_total']:,} rows)"
    )
    q_table.add_column("source_table", style="magenta")
    q_table.add_column("rejection_reason", style="yellow")
    q_table.add_column("rows", justify="right")
    for key, cnt in metrics["quarantine_by_source_reason"].items():
        source_table, reason = key.split("::", 1)
        q_table.add_row(source_table, reason, f"{cnt:,}")
    console.print(q_table)

    fin_table = Table(title="Financial Sums Reconciliation")
    fin_table.add_column("Metric", style="cyan")
    fin_table.add_column("raw", justify="right", no_wrap=True)
    fin_table.add_column("clean", justify="right", no_wrap=True)
    fin_table.add_column("quarantine", justify="right", no_wrap=True)
    fin_table.add_column("clean + quar", justify="right", no_wrap=True)
    fin_table.add_column("diff", justify="right", no_wrap=True)

    sums = metrics["financial_sums"]
    for label, suffix in (
        ("order_items.price", "price"),
        ("order_items.freight_value", "freight"),
        ("order_payments.payment_value", "payment"),
    ):
        r_val = Decimal(sums[f"raw_{suffix}"])
        c_val = Decimal(sums[f"clean_{suffix}"])
        q_val = Decimal(sums[f"quarantine_{suffix}"])
        acc = c_val + q_val
        diff = r_val - acc
        fin_table.add_row(
            label,
            f"{r_val:,.2f}",
            f"{c_val:,.2f}",
            f"{q_val:,.2f}",
            f"{acc:,.2f}",
            f"{diff:.2f}",
        )
    console.print(fin_table)

    lineage = metrics["load_lineage"]
    lineage_table = Table(
        title=f"dlt Load Lineage (_dlt_loads entries: {lineage['dlt_loads_count']})"
    )
    lineage_table.add_column("_dlt_load_id", style="green", no_wrap=True)
    lineage_table.add_column("min_purchase_ts")
    lineage_table.add_column("max_purchase_ts")
    lineage_table.add_column("clean_orders rows", justify="right", no_wrap=True)
    for entry in lineage["clean_orders_by_load_id"]:
        lineage_table.add_row(
            entry["load_id"],
            entry["min_purchase_ts"] or "-",
            entry["max_purchase_ts"] or "-",
            f"{entry['row_count']:,}",
        )
    console.print(lineage_table)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Verify Olist DuckDB pipeline metrics, reconciliation, and idempotency."
    )
    parser.add_argument(
        "--db-path",
        type=Path,
        default=Path("data/olist.duckdb"),
        help="Path to the Olist DuckDB database.",
    )
    parser.add_argument(
        "--save-snapshot",
        type=Path,
        default=None,
        help="Optional JSON file path to save collected metrics snapshot.",
    )
    parser.add_argument(
        "--compare-snapshot",
        type=Path,
        default=None,
        help="Optional JSON snapshot path to assert idempotency against.",
    )
    args = parser.parse_args()

    console = Console()
    metrics = collect_metrics(args.db_path)
    render_report(metrics, console)

    if args.save_snapshot is not None:
        args.save_snapshot.parent.mkdir(parents=True, exist_ok=True)
        args.save_snapshot.write_text(
            json.dumps(metrics, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        print(f"Saved metrics snapshot to {args.save_snapshot}")

    if args.compare_snapshot is not None:
        before = json.loads(args.compare_snapshot.read_text(encoding="utf-8"))
        try:
            assert_idempotent(before, metrics)
        except AssertionError as exc:
            print(str(exc), file=sys.stderr)
            sys.exit(1)
        print("IDEMPOTENCY CHECK: PASSED")


if __name__ == "__main__":
    main()
