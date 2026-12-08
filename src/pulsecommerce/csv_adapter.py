import csv
import io
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

from pulsecommerce.normalize import CENT, ORDER_NAMESPACE, parse_money


REQUIRED_COLUMNS = {
    "orderid",
    "customerid",
    "orderdate",
    "productcategory",
    "productsubcategory",
    "unitprice",
    "quantity",
    "totalamount",
}


def _read_rows(payload: bytes) -> list[dict[str, str]]:
    try:
        text = payload.decode("utf-8-sig")
    except UnicodeDecodeError as error:
        raise ValueError("Kaggle CSV must be UTF-8 encoded") from error

    reader = csv.DictReader(io.StringIO(text))
    if reader.fieldnames is None:
        raise ValueError("Kaggle CSV is missing its header row")
    columns = {name.strip().lower(): name for name in reader.fieldnames if name}
    missing = REQUIRED_COLUMNS - set(columns)
    if missing:
        raise ValueError("Kaggle CSV is missing required columns: " + ", ".join(sorted(missing)))
    return [
        {key: (row.get(actual_name) or "").strip() for key, actual_name in columns.items()}
        for row in reader
    ]


def csv_row_count(payload: bytes) -> int:
    return len(_read_rows(payload))


def _parse_timestamp(value: str) -> datetime:
    if not value:
        raise ValueError("OrderDate must not be empty")
    parsed = None
    for date_format in (
        "%m/%d/%Y",
        "%Y-%m-%d",
        "%Y-%m-%dT%H:%M:%S",
    ):
        try:
            parsed = datetime.strptime(value, date_format)
            break
        except ValueError:
            continue
    if parsed is None:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as error:
            raise ValueError(
                "OrderDate must be an ISO 8601 or M/D/YYYY timestamp"
            ) from error
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def normalize_kaggle_csv(payload: bytes) -> list[dict[str, Any]]:
    rows = _read_rows(payload)
    grouped: dict[str, dict[str, Any]] = {}

    for row_number, row in enumerate(rows, start=2):
        order_id = row["orderid"]
        if not order_id:
            raise ValueError("OrderID must not be empty (CSV row " + str(row_number) + ")")
        try:
            quantity = int(row["quantity"])
        except ValueError as error:
            raise ValueError("Quantity must be an integer (CSV row " + str(row_number) + ")") from error
        if quantity <= 0:
            raise ValueError("Quantity must be a positive integer (CSV row " + str(row_number) + ")")

        unit_price = parse_money(row["unitprice"])
        line_total = parse_money(row["totalamount"])
        percent_text = row.get("discountpercent", "")
        discount_percent = parse_money(percent_text) if percent_text else Decimal("0")
        if discount_percent > 100:
            raise ValueError("DiscountPercent must not exceed 100")
        discount_amount = (
            unit_price * quantity * discount_percent / Decimal("100")
        ).quantize(CENT)

        order = grouped.get(order_id)
        if order is None:
            order_time = _parse_timestamp(row["orderdate"])
            order = {
                "id": str(uuid.uuid5(ORDER_NAMESPACE, "kaggle_csv:" + order_id)),
                "source": "kaggle_csv",
                "source_order_id": order_id,
                "customer_ref": row["customerid"] or None,
                "order_time_utc": order_time,
                "currency": "USD",
                "subtotal": Decimal("0"),
                "discount_total": Decimal("0"),
                "grand_total": Decimal("0"),
                "status": "historical",
                "items": [],
            }
            grouped[order_id] = order
        elif order["customer_ref"] != (row["customerid"] or None):
            raise ValueError("CustomerID differs within order " + order_id)

        order["subtotal"] += unit_price * quantity
        order["discount_total"] += discount_amount
        order["grand_total"] += line_total
        order["items"].append(
            {
                "source_line_id": str(row_number),
                "product_ref": row["productsubcategory"] or row["productcategory"] or None,
                "product_name": row["productsubcategory"]
                or row["productcategory"]
                or "Unknown product",
                "quantity": quantity,
                "unit_price": unit_price,
                "discount_amount": discount_amount,
                "line_total": line_total,
            }
        )

    return list(grouped.values())
