import csv
import io
import json
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

from pulsecommerce.normalize import ORDER_NAMESPACE, parse_money

OLIST_FILES = {
    "orders": "olist_orders_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "items": "olist_order_items_dataset.csv",
    "products": "olist_products_dataset.csv",
}
OLIST_TRANSLATION = "product_category_name_translation.csv"


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            raise ValueError("Olist CSV is missing its header row: " + path.name)
        return [{key.strip(): (value or "").strip() for key, value in row.items()} for row in reader]


def build_olist_payload(
    data_dir: Path, manifest: dict[str, dict[str, str]] | None = None,
) -> tuple[bytes, int]:
    def input_path(name: str) -> Path:
        return data_dir / (manifest[name]["staged_path"] if manifest is not None else name)

    required = {key: input_path(filename) for key, filename in OLIST_FILES.items()}
    missing = [path.name for path in required.values() if not path.is_file()]
    if missing:
        raise FileNotFoundError("Missing Olist CSV files: " + ", ".join(missing))

    orders = {row["order_id"]: row for row in _read_csv(required["orders"])}
    customers = {row["customer_id"]: row for row in _read_csv(required["customers"])}
    products = {row["product_id"]: row for row in _read_csv(required["products"])}

    translations = {}
    has_translation = OLIST_TRANSLATION in manifest if manifest is not None else (data_dir / OLIST_TRANSLATION).is_file()
    if has_translation:
        translations = {
            row["product_category_name"]: row["product_category_name_english"]
            for row in _read_csv(input_path(OLIST_TRANSLATION))
        }

    enriched_rows = []
    for item in _read_csv(required["items"]):
        order = orders.get(item["order_id"])
        if order is None:
            raise ValueError("Olist item refers to a missing order: " + item["order_id"])
        customer = customers.get(order["customer_id"], {})
        product = products.get(item["product_id"], {})
        category = product.get("product_category_name", "")
        enriched_rows.append(
            {
                "order_id": item["order_id"],
                "order_status": order["order_status"],
                "order_timestamp": order["order_purchase_timestamp"],
                "customer_ref": customer.get("customer_unique_id") or order["customer_id"],
                "item_id": item["order_item_id"],
                "product_id": item["product_id"],
                "product_name": translations.get(category, category or "Unknown product"),
                "price": item["price"],
                "freight": item["freight_value"],
            }
        )

    payload = json.dumps({"source": "olist", "rows": enriched_rows}, ensure_ascii=False).encode("utf-8")
    order_count = len({row["order_id"] for row in enriched_rows})
    return payload, order_count


def normalize_olist(payload: bytes) -> list[dict[str, Any]]:
    try:
        data = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("Olist payload is not valid JSON") from error
    rows = data.get("rows") if isinstance(data, dict) else None
    if not isinstance(rows, list):
        raise ValueError("Olist payload must contain a rows list")

    grouped: dict[str, dict[str, Any]] = {}
    for row_number, row in enumerate(rows, start=1):
        order_id = str(row.get("order_id", "")).strip()
        if not order_id:
            raise ValueError("Olist order_id must not be empty")

        if order_id not in grouped:
            timestamp = str(row.get("order_timestamp", ""))
            try:
                order_time = datetime.strptime(timestamp, "%Y-%m-%d %H:%M:%S")
            except ValueError as error:
                raise ValueError("Olist order timestamp must use YYYY-MM-DD HH:MM:SS") from error
            order_time = order_time.replace(tzinfo=timezone.utc)
            grouped[order_id] = {
                "id": str(uuid.uuid5(ORDER_NAMESPACE, "olist:" + order_id)),
                "source": "olist",
                "source_order_id": order_id,
                "customer_ref": str(row.get("customer_ref", "")) or None,
                "order_time_utc": order_time,
                "currency": "BRL",
                "subtotal": Decimal("0"),
                "discount_total": Decimal("0"),
                "shipping_total": Decimal("0"),
                "grand_total": Decimal("0"),
                "status": str(row.get("order_status", "unknown")),
                "items": [],
            }

        order = grouped[order_id]
        unit_price = parse_money(row["price"])
        freight = parse_money(row["freight"])
        order["subtotal"] += unit_price
        order["shipping_total"] += freight
        order["grand_total"] += unit_price + freight
        order["items"].append(
            {
                "source_line_id": str(row.get("item_id", row_number)),
                "product_ref": str(row.get("product_id", "")) or None,
                "product_name": str(row.get("product_name", "Unknown product")),
                "quantity": 1,
                "unit_price": unit_price,
                "discount_amount": Decimal("0"),
                "line_total": unit_price,
            }
        )

    return list(grouped.values())
