import json
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any


CENT = Decimal("0.01")
ORDER_NAMESPACE = uuid.UUID("c67f1014-f273-4a14-9de6-e8469cd780f3")


def parse_money(value: Any) -> Decimal:
    try:
        amount = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as error:
        raise ValueError("Values must be valid decimal numbers") from error
    if not amount.is_finite() or amount < 0:
        raise ValueError("Values must be finite and non-negative")
    return amount.quantize(CENT, rounding=ROUND_HALF_UP)


def normalize_dummyjson(payload: bytes, source: str = "dummyjson") -> list[dict[str, Any]]:
    try:
        data = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("DummyJSON batch is not valid JSON") from error

    carts = data.get("carts") if isinstance(data, dict) else None
    if not isinstance(carts, list):
        raise ValueError("DummyJSON payload must contain a carts list")

    normalized = []
    now = datetime.now(timezone.utc)
    for cart in carts:
        if not isinstance(cart, dict) or cart.get("id") is None:
            raise ValueError("Each cart must be an object with an id")

        source_order_id = str(cart["id"])
        products = cart.get("products")
        if not isinstance(products, list):
            raise ValueError("Each cart must contain a products list")

        items = []
        subtotal = Decimal("0")
        for product in products:
            if not isinstance(product, dict) or product.get("id") is None:
                raise ValueError("Each cart product must be an object with an id")
            quantity = product.get("quantity")
            if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity <= 0:
                raise ValueError("Product quantities must be positive integers")
            unit_price = parse_money(product.get("price"))
            line_total = parse_money(product.get("discountedTotal", product.get("total", unit_price * quantity)))
            subtotal += unit_price * quantity
            items.append(
                {
                    "source_line_id": str(product["id"]),
                    "product_ref": str(product["id"]),
                    "product_name": str(product.get("title", "Unknown product")),
                    "quantity": quantity,
                    "unit_price": unit_price,
                    "discount_amount": max(
                        Decimal("0"), unit_price * quantity - line_total
                    ).quantize(CENT),
                    "line_total": line_total,
                }
            )

        reported_total = parse_money(cart.get("total", subtotal))
        item_total = sum((item["line_total"] for item in items), Decimal("0"))
        grand_total = parse_money(cart.get("discountedTotal", item_total if items else reported_total))
        discount_total = max(Decimal("0"), reported_total - grand_total).quantize(CENT)
        normalized.append(
            {
                "id": str(uuid.uuid5(ORDER_NAMESPACE, source + ":" + source_order_id)),
                "source": source,
                "source_order_id": source_order_id,
                "customer_ref": str(cart.get("userId", "")) or None,
                "order_time_utc": now,
                "currency": "USD",
                "subtotal": reported_total,
                "discount_total": discount_total,
                "grand_total": grand_total,
                "status": "synthetic_order" if source == "synthetic" else "synthetic_cart",
                "items": items,
            }
        )
    return normalized
