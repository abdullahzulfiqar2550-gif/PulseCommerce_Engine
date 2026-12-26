"""Fetch and normalize read-only WooCommerce order snapshots."""

import json
from collections.abc import Iterator
from datetime import datetime, timezone
from decimal import Decimal
from email.utils import parsedate_to_datetime
from urllib.parse import urlsplit
from uuid import uuid5

import requests

from pulsecommerce.normalize import ORDER_NAMESPACE, parse_money

ORDER_FIELDS = (
    "id", "customer_id", "date_created_gmt", "currency", "status",
    "discount_total", "shipping_total", "total_tax", "total",
)
LINE_FIELDS = (
    "id", "product_id", "variation_id", "sku", "name", "quantity", "subtotal", "total",
)
REQUEST_FIELDS = ",".join((*ORDER_FIELDS, "line_items"))


class WooCommerceHTTPError(RuntimeError):
    def __init__(self, status: int, retry_after: str | None):
        super().__init__(f"WooCommerce order request returned HTTP {status}")
        self.status = status
        self.retry_after_seconds = 0
        if retry_after:
            try:
                self.retry_after_seconds = max(0, int(retry_after))
            except ValueError:
                try:
                    retry_at = parsedate_to_datetime(retry_after)
                    if retry_at.tzinfo is None:
                        retry_at = retry_at.replace(tzinfo=timezone.utc)
                    self.retry_after_seconds = max(0, (retry_at - datetime.now(timezone.utc)).total_seconds())
                except (TypeError, ValueError, OverflowError):
                    pass


def validate_endpoint(base_url: str) -> str:
    parsed = urlsplit(base_url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("WC_STORE_URL must be an HTTPS store URL without credentials")
    if parsed.query or parsed.fragment:
        raise ValueError("WC_STORE_URL must not include a query or fragment")
    return base_url.rstrip("/") + "/wp-json/wc/v3/orders"


def _copy_fields(record: dict, names: tuple[str, ...]) -> dict:
    if not isinstance(record, dict):
        raise ValueError("WooCommerce order and line records must be JSON objects")
    projection = {name: record[name] for name in names if name in record}
    if any(value is not None and not isinstance(value, (str, int, float)) for value in projection.values()):
        raise ValueError("WooCommerce returned a nested value in a scalar order field")
    return projection


def _project_orders(orders: object) -> list[dict]:
    if not isinstance(orders, list):
        raise ValueError("WooCommerce order response must be a list")
    result = []
    for order in orders:
        projected = _copy_fields(order, ORDER_FIELDS)
        lines = order.get("line_items")
        if not isinstance(lines, list):
            raise ValueError("WooCommerce orders must include a line_items list")
        projected["line_items"] = [_copy_fields(line, LINE_FIELDS) for line in lines]
        result.append(projected)
    return result


def fetch_order_pages(
    endpoint: str,
    key: str,
    secret: str,
    since: datetime,
    until: datetime,
    max_bytes: int,
) -> Iterator[tuple[bytes, int]]:
    if not key or not secret:
        raise ValueError("Set WC_CONSUMER_KEY and WC_CONSUMER_SECRET before importing")
    if since >= until:
        raise ValueError("The WooCommerce start time must be before the end time")

    params = {
        "_fields": REQUEST_FIELDS,
        "after": since.isoformat(timespec="seconds"),
        "before": until.isoformat(timespec="seconds"),
        "dates_are_gmt": "true",
        "order": "asc",
        "orderby": "date",
        "per_page": 100,
    }
    with requests.Session() as session:
        page = 1
        expected_pages = None
        while True:
            with session.get(
                endpoint, params={**params, "page": page}, auth=(key, secret),
                timeout=(3, 30), stream=True, allow_redirects=False,
            ) as response:
                if response.status_code != 200:
                    raise WooCommerceHTTPError(
                        response.status_code, response.headers.get("Retry-After")
                    )
                raw = bytearray()
                for chunk in response.iter_content(chunk_size=65536):
                    raw.extend(chunk)
                    if len(raw) > max_bytes:
                        raise ValueError("WooCommerce response exceeds the configured byte limit")
                try:
                    total_pages = int(response.headers["X-WP-TotalPages"])
                except (KeyError, ValueError) as error:
                    raise ValueError("WooCommerce did not provide a valid pagination header") from error

            orders = _project_orders(json.loads(raw))
            if expected_pages is None:
                expected_pages = total_pages
            if total_pages < 0 or total_pages != expected_pages or bool(orders) != (total_pages > 0):
                raise ValueError("Inconsistent WooCommerce pagination. Retry this import window.")
            if orders:
                # WordPress can select the line_items array, including private custom metadata.
                # Persist only the documented order and item fields.
                staged_page = {"store": endpoint, "orders": orders}
                yield json.dumps(staged_page, separators=(",", ":")).encode("utf-8"), len(orders)
            if page >= total_pages:
                break
            page += 1


def _normalize_line(line: dict) -> dict:
    quantity = line.get("quantity")
    if type(quantity) is not int or quantity < 1:
        raise ValueError("WooCommerce line quantity must be a positive integer")
    if type(line.get("id")) is not int or line["id"] < 1:
        raise ValueError("WooCommerce line item must have a positive numeric ID")
    subtotal = parse_money(line.get("subtotal"))
    total = parse_money(line.get("total"))
    product_ref = line.get("variation_id") or line.get("product_id")
    return {
        "source_line_id": str(line["id"]),
        "product_ref": str(product_ref) if product_ref else None,
        "sku": line.get("sku") or None,
        "product_name": line.get("name") or "Unknown product",
        "quantity": quantity,
        "unit_price": parse_money(subtotal / quantity),
        "discount_amount": max(Decimal("0"), subtotal - total),
        "line_total": total,
        "subtotal": subtotal,
    }


def normalize_woocommerce(payload: bytes) -> list[dict]:
    document = json.loads(payload)
    if not isinstance(document, dict) or not isinstance(document.get("store"), str):
        raise ValueError("WooCommerce batch must identify its source store")
    store = document["store"]
    normalized = []
    for order in _project_orders(document.get("orders")):
        if type(order.get("id")) is not int or order["id"] < 1:
            raise ValueError("WooCommerce order must have a positive numeric ID")
        source_id = store + "#" + str(order["id"])
        currency = order.get("currency", "")
        if not isinstance(currency, str) or len(currency) != 3 or not currency.isascii() or not currency.isalpha():
            raise ValueError("WooCommerce order must include a three-letter currency")
        created_at = datetime.fromisoformat(order["date_created_gmt"])
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=timezone.utc)

        items = [_normalize_line(line) for line in order["line_items"]]
        subtotal = sum((item["subtotal"] for item in items), Decimal("0"))
        normalized.append({
            "id": str(uuid5(ORDER_NAMESPACE, "woocommerce:" + source_id)),
            "source": "woocommerce",
            "source_order_id": source_id,
            "customer_ref": str(order["customer_id"]) if order.get("customer_id") else None,
            "order_time_utc": created_at.astimezone(timezone.utc),
            "currency": currency.upper(),
            "subtotal": subtotal,
            "discount_total": parse_money(order.get("discount_total")),
            "tax_total": parse_money(order.get("total_tax")),
            "shipping_total": parse_money(order.get("shipping_total")),
            "grand_total": parse_money(order.get("total")),
            "status": order.get("status") or "unknown",
            "items": items,
        })
    return normalized
