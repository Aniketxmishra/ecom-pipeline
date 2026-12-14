"""Seeded demo data generator for the e-commerce pipeline.

Generates three reproducible raw datasets under ``data/raw/``:
- ``customers/``: NDJSON batches with changing customer attributes over time,
  null emails, and mixed timestamp formats.
- ``orders/``: MySQL-style CSV exports with duplicate order rows, null values,
  and mixed timestamp formats.
- ``events/``: NDJSON clickstream logs linked to customers and orders, with
  multi-event sessions, mixed timestamp formats, and orphan references.

Re-running cleanly overwrites ``data/raw/`` so output is deterministic.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import shutil
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


DEFAULT_SEED = 42
DEFAULT_NUM_CUSTOMERS = 500
DEFAULT_NUM_ORDERS = 5000
BASE_TIME = datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc)

REGIONS = ("NA", "EMEA", "APAC", "LATAM")
REGION_WEIGHTS = (0.45, 0.25, 0.20, 0.10)
LOYALTY_TIERS = ("bronze", "silver", "gold", "platinum")
ORDER_STATUSES = ("completed", "completed", "completed", "completed", "pending", "cancelled", "refunded")
PAYMENT_METHODS = ("card", "paypal", "apple_pay", "bank_transfer")
DEVICE_TYPES = ("desktop", "mobile", "tablet")

FIRST_NAMES = (
    "Aarav", "Maya", "Liam", "Sofia", "Noah", "Elena", "Ethan", "Chloe",
    "Mateo", "Aria", "Lucas", "Zoe", "Oliver", "Nadia", "Leo", "Hana",
    "Daniel", "Priya", "Samuel", "Clara", "Julian", "Amara", "Henry", "Iris",
)
LAST_NAMES = (
    "Patel", "Chen", "Garcia", "Smith", "Kim", "Muller", "Silva", "Johnson",
    "Tanaka", "Brown", "Lopez", "Singh", "Martin", "Kowalski", "Nguyen", "Ali",
    "Davis", "Rossi", "Wilson", "Nakamura", "Clark", "Hernandez", "Lee", "Scott",
)
EMAIL_DOMAINS = ("example.com", "shopmail.org", "inbox.net", "mailtest.io")
PAGE_PATHS = ("/", "/search", "/category/electronics", "/category/home", "/product/item", "/cart", "/checkout")


@dataclass(frozen=True)
class GenerationStats:
    """Summary counts for generated datasets and injected data issues."""

    customer_batches: int
    customer_records: int
    unique_customers: int
    null_email_records: int
    order_files: int
    order_rows: int
    unique_orders: int
    duplicate_order_rows: int
    null_order_fields: int
    event_files: int
    event_records: int
    sessions: int
    orphan_events: int


def format_mixed_timestamp(dt: datetime, rng: random.Random, mysql_biased: bool = False) -> str:
    """Format a UTC datetime using one of several realistic timestamp formats."""
    if mysql_biased:
        formats = (
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%dT%H:%M:%SZ",
            "%m/%d/%Y %H:%M:%S",
        )
    else:
        formats = (
            "%Y-%m-%dT%H:%M:%SZ",
            "%Y-%m-%d %H:%M:%S",
            "%Y/%m/%d %H:%M:%S",
            "%Y-%m-%dT%H:%M:%S+00:00",
        )
    return dt.strftime(rng.choice(formats))


def _prepare_output_dir(output_dir: Path) -> dict[str, Path]:
    """Remove any prior generated raw data and recreate clean source directories."""
    if output_dir.exists():
        shutil.rmtree(output_dir)
    subdirs = {
        "customers": output_dir / "customers",
        "orders": output_dir / "orders",
        "events": output_dir / "events",
    }
    for path in subdirs.values():
        path.mkdir(parents=True, exist_ok=True)
    return subdirs


def _generate_customers(
    customers_dir: Path,
    num_customers: int,
    rng: random.Random,
) -> tuple[list[dict[str, Any]], int, int]:
    """Generate 3 incremental customer JSON batches with SCD-style updates and null emails."""
    current_state: list[dict[str, Any]] = []
    null_email_records = 0

    # Batch 1: initial full snapshot
    batch1_records: list[dict[str, Any]] = []
    for i in range(1, num_customers + 1):
        customer_id = f"CUST-{i:04d}"
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        has_null_email = rng.random() < 0.06
        email = None if has_null_email else f"{first.lower()}.{last.lower()}.{i}@{rng.choice(EMAIL_DOMAINS)}"
        if email is None:
            null_email_records += 1

        created_dt = BASE_TIME - timedelta(days=rng.randint(15, 365), hours=rng.randint(0, 23), minutes=rng.randint(0, 59))
        updated_dt = BASE_TIME + timedelta(hours=rng.randint(0, 12), minutes=rng.randint(0, 59))
        region = rng.choices(REGIONS, weights=REGION_WEIGHTS, k=1)[0]
        tier = rng.choices(LOYALTY_TIERS, weights=(0.50, 0.28, 0.16, 0.06), k=1)[0]

        record = {
            "customer_id": customer_id,
            "first_name": first,
            "last_name": last,
            "email": email,
            "region": region,
            "loyalty_tier": tier,
            "marketing_opt_in": rng.random() < 0.70,
            "created_at": format_mixed_timestamp(created_dt, rng),
            "updated_at": format_mixed_timestamp(updated_dt, rng),
            "source_batch": "customers_batch_001",
            "_updated_dt": updated_dt,
            "_created_dt": created_dt,
        }
        current_state.append(record)
        batch1_records.append(record)

    # Batch 2 and Batch 3: attribute changes (tier upgrades, region moves, opt-in flips, email updates)
    batches: list[tuple[str, list[dict[str, Any]]]] = [("customers_batch_001.json", batch1_records)]
    for batch_idx in (2, 3):
        batch_name = f"customers_batch_{batch_idx:03d}"
        sample_indices = sorted(rng.sample(range(num_customers), k=max(1, int(num_customers * 0.16))))
        batch_records: list[dict[str, Any]] = []
        for idx in sample_indices:
            base = dict(current_state[idx])
            updated_dt = BASE_TIME + timedelta(days=batch_idx * 7, hours=rng.randint(0, 23), minutes=rng.randint(0, 59))
            # Mutate one or more attributes
            change_kind = rng.choice(("tier", "region", "email", "opt_in"))
            if change_kind == "tier":
                tier_pos = LOYALTY_TIERS.index(base["loyalty_tier"])
                base["loyalty_tier"] = LOYALTY_TIERS[min(len(LOYALTY_TIERS) - 1, tier_pos + 1)]
            elif change_kind == "region":
                other_regions = [r for r in REGIONS if r != base["region"]]
                base["region"] = rng.choice(other_regions)
            elif change_kind == "email":
                if rng.random() < 0.20:
                    base["email"] = None
                else:
                    base["email"] = f"{base['first_name'].lower()}.{base['last_name'].lower()}.{idx + 1}+v{batch_idx}@{rng.choice(EMAIL_DOMAINS)}"
            else:
                base["marketing_opt_in"] = not base["marketing_opt_in"]

            if base["email"] is None:
                null_email_records += 1

            base["updated_at"] = format_mixed_timestamp(updated_dt, rng)
            base["source_batch"] = batch_name
            base["_updated_dt"] = updated_dt
            current_state[idx] = base
            batch_records.append(base)

        batches.append((f"{batch_name}.json", batch_records))

    total_records = 0
    for filename, recs in batches:
        out_path = customers_dir / filename
        with out_path.open("w", encoding="utf-8", newline="\n") as fh:
            for rec in recs:
                serializable = {k: v for k, v in rec.items() if not k.startswith("_")}
                fh.write(json.dumps(serializable) + "\n")
                total_records += 1

    return current_state, total_records, null_email_records


def _generate_orders(
    orders_dir: Path,
    customers: list[dict[str, Any]],
    num_orders: int,
    rng: random.Random,
) -> tuple[list[dict[str, Any]], int, int, int, int]:
    """Generate MySQL-style CSV order exports with duplicates, nulls, and mixed timestamps."""
    base_orders: list[dict[str, Any]] = []
    null_fields_count = 0

    for i in range(1, num_orders + 1):
        order_id = f"ORD-{i:05d}"
        cust = rng.choice(customers)
        order_dt = BASE_TIME + timedelta(
            days=rng.randint(0, 29),
            hours=rng.randint(0, 23),
            minutes=rng.randint(0, 59),
            seconds=rng.randint(0, 59),
        )
        updated_dt = order_dt + timedelta(minutes=rng.randint(1, 180))
        subtotal = round(rng.uniform(15.0, 480.0), 2)
        has_discount = rng.random() < 0.30
        discount = round(subtotal * rng.uniform(0.05, 0.25), 2) if has_discount else None
        total = round(subtotal - (discount or 0.0), 2)

        # Inject MySQL-style NULLs (\N) into optional/noisy columns
        region_val: str = cust["region"]
        if rng.random() < 0.015:
            region_val = r"\N"
            null_fields_count += 1

        total_str = f"{total:.2f}"
        if rng.random() < 0.005:
            total_str = r"\N"
            null_fields_count += 1

        if discount is None:
            discount_str = r"\N"
            null_fields_count += 1
        else:
            discount_str = f"{discount:.2f}"

        row = {
            "order_id": order_id,
            "customer_id": cust["customer_id"],
            "order_timestamp": format_mixed_timestamp(order_dt, rng, mysql_biased=True),
            "order_status": rng.choice(ORDER_STATUSES),
            "region": region_val,
            "subtotal_amount": f"{subtotal:.2f}",
            "discount_amount": discount_str,
            "total_amount": total_str,
            "currency": "USD",
            "payment_method": rng.choice(PAYMENT_METHODS),
            "updated_at": format_mixed_timestamp(updated_dt, rng, mysql_biased=True),
            "_order_dt": order_dt,
            "_updated_dt": updated_dt,
            "_cust_region": cust["region"],
        }
        base_orders.append(row)

    # Inject ~3% duplicate orders (mix of exact duplicates and newer status updates)
    num_dupes = max(1, int(num_orders * 0.03))
    dupe_sources = rng.sample(base_orders, k=num_dupes)
    dupe_rows: list[dict[str, Any]] = []
    for idx, orig in enumerate(dupe_sources):
        dup = dict(orig)
        if idx % 2 == 0:
            # Late-arriving status update with newer updated_at
            newer_dt = orig["_updated_dt"] + timedelta(minutes=rng.randint(15, 240))
            dup["updated_at"] = format_mixed_timestamp(newer_dt, rng, mysql_biased=True)
            if dup["order_status"] == "pending":
                dup["order_status"] = "completed"
        dupe_rows.append(dup)

    all_rows = base_orders + dupe_rows
    rng.shuffle(all_rows)

    # Split across 3 MySQL-style CSV export files
    fieldnames = [
        "order_id",
        "customer_id",
        "order_timestamp",
        "order_status",
        "region",
        "subtotal_amount",
        "discount_amount",
        "total_amount",
        "currency",
        "payment_method",
        "updated_at",
    ]
    num_files = 3
    chunk_size = (len(all_rows) + num_files - 1) // num_files
    for file_idx in range(num_files):
        chunk = all_rows[file_idx * chunk_size : (file_idx + 1) * chunk_size]
        out_path = orders_dir / f"orders_export_{file_idx + 1:03d}.csv"
        with out_path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=fieldnames)
            writer.writeheader()
            for row in chunk:
                writer.writerow({k: row[k] for k in fieldnames})

    return base_orders, num_files, len(all_rows), num_dupes, null_fields_count


def _generate_events(
    events_dir: Path,
    customers: list[dict[str, Any]],
    orders: list[dict[str, Any]],
    rng: random.Random,
) -> tuple[int, int, int, int]:
    """Generate clickstream JSON events linked to customers/orders, plus orphan events."""
    events: list[dict[str, Any]] = []
    event_counter = 1
    session_counter = 1

    # 1. Order-linked purchase sessions (3-5 events per order, ending in purchase)
    funnel_steps = ("page_view", "product_view", "add_to_cart", "checkout_start", "purchase")
    for order in orders:
        session_id = f"SES-{session_counter:06d}"
        session_counter += 1
        step_count = rng.randint(3, 5)
        chosen_steps = funnel_steps[-step_count:]
        order_dt: datetime = order["_order_dt"]
        device = rng.choice(DEVICE_TYPES)
        # Walk backwards from order_dt so the purchase event lands near order_dt
        cursor_dt = order_dt - timedelta(seconds=rng.randint(90, 1200))

        for step_idx, step in enumerate(chosen_steps):
            if step_idx > 0:
                cursor_dt += timedelta(seconds=rng.randint(20, 300))
            is_purchase = step == "purchase"
            events.append(
                {
                    "event_id": f"EVT-{event_counter:06d}",
                    "session_id": session_id,
                    "customer_id": order["customer_id"],
                    "order_id": order["order_id"] if is_purchase else None,
                    "event_type": step,
                    "event_timestamp": format_mixed_timestamp(cursor_dt, rng),
                    "page_url": "/checkout" if step in ("checkout_start", "purchase") else rng.choice(PAGE_PATHS[:-1]),
                    "device_type": device,
                }
            )
            event_counter += 1

    # 2. Browse-only sessions (~15% of order count) for non-converting traffic
    num_browse_sessions = max(5, int(len(orders) * 0.15))
    for _ in range(num_browse_sessions):
        session_id = f"SES-{session_counter:06d}"
        session_counter += 1
        cust = rng.choice(customers)
        cursor_dt = BASE_TIME + timedelta(days=rng.randint(0, 29), hours=rng.randint(0, 23), minutes=rng.randint(0, 59))
        device = rng.choice(DEVICE_TYPES)
        num_steps = rng.randint(2, 4)
        for step_idx in range(num_steps):
            if step_idx > 0:
                cursor_dt += timedelta(seconds=rng.randint(15, 240))
            step = rng.choice(("page_view", "product_view", "add_to_cart"))
            events.append(
                {
                    "event_id": f"EVT-{event_counter:06d}",
                    "session_id": session_id,
                    "customer_id": cust["customer_id"],
                    "order_id": None,
                    "event_type": step,
                    "event_timestamp": format_mixed_timestamp(cursor_dt, rng),
                    "page_url": rng.choice(PAGE_PATHS[:-1]),
                    "device_type": device,
                }
            )
            event_counter += 1

    # 3. Inject orphan events (~0.4% of events) with unknown customer_id and/or order_id
    num_orphans = max(10, int(len(events) * 0.004))
    for i in range(num_orphans):
        session_id = f"SES-{session_counter:06d}"
        session_counter += 1
        orphan_dt = BASE_TIME + timedelta(days=rng.randint(0, 29), hours=rng.randint(0, 23))
        if i % 3 == 0:
            cust_id: str | None = None
            ord_id: str | None = f"ORD-{90000 + i:05d}"
            ev_type = "purchase"
        elif i % 3 == 1:
            cust_id = f"CUST-{9000 + i:04d}"
            ord_id = None
            ev_type = "product_view"
        else:
            cust_id = f"CUST-{9000 + i:04d}"
            ord_id = f"ORD-{90000 + i:05d}"
            ev_type = "checkout_start"

        events.append(
            {
                "event_id": f"EVT-{event_counter:06d}",
                "session_id": session_id,
                "customer_id": cust_id,
                "order_id": ord_id,
                "event_type": ev_type,
                "event_timestamp": format_mixed_timestamp(orphan_dt, rng),
                "page_url": "/product/item",
                "device_type": rng.choice(DEVICE_TYPES),
            }
        )
        event_counter += 1

    # Sort chronologically by event_id order or shuffle lightly across 5 NDJSON partitions
    num_files = 5
    chunk_size = (len(events) + num_files - 1) // num_files
    for file_idx in range(num_files):
        chunk = events[file_idx * chunk_size : (file_idx + 1) * chunk_size]
        out_path = events_dir / f"events_part_{file_idx + 1:03d}.json"
        with out_path.open("w", encoding="utf-8", newline="\n") as fh:
            for rec in chunk:
                fh.write(json.dumps(rec) + "\n")

    return num_files, len(events), session_counter - 1, num_orphans


def generate_all(
    output_dir: Path,
    seed: int = DEFAULT_SEED,
    num_customers: int = DEFAULT_NUM_CUSTOMERS,
    num_orders: int = DEFAULT_NUM_ORDERS,
) -> GenerationStats:
    """Generate all seeded raw datasets cleanly into ``output_dir``."""
    rng = random.Random(seed)
    subdirs = _prepare_output_dir(output_dir)

    customers, customer_records, null_email_records = _generate_customers(
        subdirs["customers"], num_customers, rng
    )
    orders, order_files, order_rows, dup_orders, null_order_fields = _generate_orders(
        subdirs["orders"], customers, num_orders, rng
    )
    event_files, event_records, sessions, orphan_events = _generate_events(
        subdirs["events"], customers, orders, rng
    )

    return GenerationStats(
        customer_batches=3,
        customer_records=customer_records,
        unique_customers=num_customers,
        null_email_records=null_email_records,
        order_files=order_files,
        order_rows=order_rows,
        unique_orders=num_orders,
        duplicate_order_rows=dup_orders,
        null_order_fields=null_order_fields,
        event_files=event_files,
        event_records=event_records,
        sessions=sessions,
        orphan_events=orphan_events,
    )


def main() -> None:
    """CLI entrypoint for generating demo e-commerce data."""
    default_out = Path(__file__).resolve().parents[1] / "data" / "raw"
    parser = argparse.ArgumentParser(description="Generate seeded demo e-commerce datasets.")
    parser.add_argument("--output-dir", type=Path, default=default_out, help="Target raw data directory.")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="Random seed for reproducibility.")
    parser.add_argument("--customers", type=int, default=DEFAULT_NUM_CUSTOMERS, help="Number of unique customers.")
    parser.add_argument("--orders", type=int, default=DEFAULT_NUM_ORDERS, help="Number of unique orders.")
    args = parser.parse_args()

    stats = generate_all(
        output_dir=args.output_dir,
        seed=args.seed,
        num_customers=args.customers,
        num_orders=args.orders,
    )
    print(f"Generated demo data into {args.output_dir} (seed={args.seed})")
    print(
        f"  customers: {stats.customer_records} records across {stats.customer_batches} JSON batches "
        f"({stats.unique_customers} unique customers, {stats.null_email_records} null-email records)"
    )
    print(
        f"  orders:    {stats.order_rows} rows across {stats.order_files} CSV files "
        f"({stats.unique_orders} unique orders, {stats.duplicate_order_rows} duplicate rows, "
        f"{stats.null_order_fields} null fields)"
    )
    print(
        f"  events:    {stats.event_records} records across {stats.event_files} JSON files "
        f"({stats.sessions} sessions, {stats.orphan_events} orphan events)"
    )


if __name__ == "__main__":
    main()
