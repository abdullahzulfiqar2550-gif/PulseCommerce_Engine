import json
import unittest
from decimal import Decimal

from pulsecommerce.csv_adapter import normalize_kaggle_csv
from pulsecommerce.normalize import normalize_dummyjson
from pulsecommerce.olist_adapter import normalize_olist


class NormalizationTests(unittest.TestCase):
    def test_cart_uses_discounted_line_total(self):
        payload = b'{"carts":[{"id":1,"products":[{"id":2,"price":10,"quantity":2,"total":20,"discountedTotal":17}]}]}'
        [order] = normalize_dummyjson(payload)
        self.assertEqual(order["items"][0]["line_total"], Decimal("17.00"))
        self.assertEqual(order["items"][0]["discount_amount"], Decimal("3.00"))
        self.assertEqual(order["grand_total"], Decimal("17.00"))

    def test_normalizes_cart_and_items_with_decimal_money(self):
        payload = json.dumps(
            {
                "carts": [
                    {
                        "id": 41,
                        "userId": 7,
                        "total": 40.0,
                        "discountedTotal": 36.0,
                        "products": [
                            {
                                "id": 9,
                                "title": "Sample item",
                                "price": 20.0,
                                "quantity": 2,
                                "total": 40.0,
                            }
                        ],
                    }
                ]
            }
        ).encode()

        [order] = normalize_dummyjson(payload)

        self.assertEqual(order["source_order_id"], "41")
        self.assertEqual(order["grand_total"], Decimal("36.00"))
        self.assertEqual(order["discount_total"], Decimal("4.00"))
        self.assertEqual(order["items"][0]["quantity"], 2)
        self.assertEqual(order["items"][0]["unit_price"], Decimal("20.00"))
        self.assertEqual(order["id"], normalize_dummyjson(payload)[0]["id"])

    def test_rejects_non_positive_quantity(self):
        payload = json.dumps(
            {
                "carts": [
                    {
                        "id": 1,
                        "products": [
                            {"id": 2, "price": 1, "quantity": 0}
                        ],
                    }
                ]
            }
        ).encode()

        with self.assertRaisesRegex(ValueError, "positive integers"):
            normalize_dummyjson(payload)

    def test_rejects_invalid_json(self):
        with self.assertRaisesRegex(ValueError, "valid JSON"):
            normalize_dummyjson(b"{")

    def test_groups_kaggle_lines_into_idempotent_orders(self):
        payload = (
            "OrderID,CustomerID,OrderDate,ProductCategory,ProductSubCategory,"
            "UnitPrice,Quantity,TotalAmount,DiscountPercent\n"
            "A-10,C-2,2026-12-01T10:00:00,Electronics,Audio,20.00,2,36.00,10\n"
            "A-10,C-2,2026-12-01T10:00:00,Electronics,Cables,5.00,1,5.00,0\n"
        ).encode()

        [order] = normalize_kaggle_csv(payload)

        self.assertEqual(order["source_order_id"], "A-10")
        self.assertEqual(order["subtotal"], Decimal("45.00"))
        self.assertEqual(order["grand_total"], Decimal("41.00"))
        self.assertEqual(order["discount_total"], Decimal("4.00"))
        self.assertEqual(len(order["items"]), 2)

    def test_rejects_kaggle_csv_missing_required_columns(self):
        with self.assertRaisesRegex(ValueError, "missing required columns"):
            normalize_kaggle_csv(b"OrderID,CustomerID\n1,2\n")

    def test_kaggle_uses_reported_discounts_and_skips_exact_repeats(self):
        header = (b"OrderID,CustomerID,OrderDate,ProductCategory,ProductSubCategory,"
                  b"UnitPrice,Quantity,TotalAmount,DiscountPercent,DiscountAmount,FinalAmount\n")
        row = b"1,2,2026-12-01,Tools,Drill,10.05,1,10.05,10,1.01,9.04\n"
        [order] = normalize_kaggle_csv(header + row + row)
        self.assertEqual(len(order["items"]), 1)
        self.assertEqual(order["subtotal"], Decimal("10.05"))
        self.assertEqual(order["discount_total"], Decimal("1.01"))
        self.assertEqual(order["grand_total"], Decimal("9.04"))
        self.assertEqual(order["items"][0]["line_total"], Decimal("9.04"))

    def test_kaggle_rejects_inconsistent_order_dates(self):
        payload = (b"OrderID,CustomerID,OrderDate,ProductCategory,ProductSubCategory,UnitPrice,Quantity,TotalAmount\n"
                   b"1,2,2026-12-01,Tools,Drill,10,1,10\n"
                   b"1,2,2026-12-02,Tools,Bit,2,1,2\n")
        with self.assertRaisesRegex(ValueError, "OrderDate"):
            normalize_kaggle_csv(payload)

    def test_normalizes_olist_joined_rows(self):
        payload = json.dumps(
            {
                "source": "olist",
                "rows": [
                    {
                        "order_id": "O-1",
                        "order_status": "delivered",
                        "order_timestamp": "2017-10-02 10:56:33",
                        "customer_ref": "C-UNIQUE",
                        "item_id": 1,
                        "product_id": "P-1",
                        "product_name": "Furniture",
                        "price": "58.90",
                        "freight": "13.29",
                    }
                ],
            }
        ).encode()

        [order] = normalize_olist(payload)

        self.assertEqual(order["source"], "olist")
        self.assertEqual(order["currency"], "BRL")
        self.assertEqual(order["subtotal"], Decimal("58.90"))
        self.assertEqual(order["grand_total"], Decimal("72.19"))
        self.assertEqual(order["shipping_total"], Decimal("13.29"))
        self.assertEqual(order["items"][0]["line_total"], Decimal("58.90"))
        self.assertEqual(order["items"][0]["quantity"], 1)

    def test_accepts_kaggle_csv_m_d_y_dates(self):
        payload = (
            "OrderID,CustomerID,OrderDate,ProductCategory,ProductSubCategory,"
            "UnitPrice,Quantity,TotalAmount,DiscountPercent\n"
            "A-11,C-3,5/22/2022,Automotive,Tools,45.21,1,45.21,0\n"
        ).encode()

        [order] = normalize_kaggle_csv(payload)

        self.assertEqual(order["order_time_utc"].year, 2022)


if __name__ == "__main__":
    unittest.main()
