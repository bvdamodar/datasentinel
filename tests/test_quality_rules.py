import sys
import os
import unittest
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from quality_checker import (
    check_quality,
    rule_R01_null_customer_id,
    rule_R02_negative_quantity,
    rule_R03_invalid_unit_price,
    rule_R04_future_invoice_date,
    rule_R05_invalid_country,
    rule_R06_missing_stock_code,
    rule_R07_missing_description,
    rule_R08_invalid_invoice_format,
    rule_R09_cancelled_positive_qty,
    rule_R10_duplicate_invoice_sku,
    rule_R11_unit_price_outlier,
    rule_R12_stream_lag,
    _seen_invoice_sku,
)

# ── Helper: a fully valid record ──────────────────────────────────────────────
def valid_record(**overrides) -> dict:
    """Return a clean baseline record, with optional field overrides."""
    now_str = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    base = {
        "InvoiceNo":   "536365",
        "StockCode":   "85123A",
        "Description": "WHITE HANGING HEART T-LIGHT HOLDER",
        "Quantity":    "6",
        "InvoiceDate": "2010-12-01 08:26:00",
        "UnitPrice":   "2.55",
        "CustomerID":  "17850",
        "Country":     "United Kingdom",
        "produced_at": now_str,
    }
    base.update(overrides)
    return base



# R01 — Null CustomerID  (Completeness / High)
class TestR01NullCustomerID(unittest.TestCase):

    def test_pass_valid_customer_id(self):
        self.assertFalse(rule_R01_null_customer_id(valid_record()))

    def test_fail_missing_customer_id(self):
        self.assertTrue(rule_R01_null_customer_id(valid_record(CustomerID="")))

    def test_fail_nan_customer_id(self):
        self.assertTrue(rule_R01_null_customer_id(valid_record(CustomerID="nan")))

    def test_fail_none_string(self):
        self.assertTrue(rule_R01_null_customer_id(valid_record(CustomerID="None")))

    def test_fail_whitespace_only(self):
        self.assertTrue(rule_R01_null_customer_id(valid_record(CustomerID="   ")))



# R02 — Negative Quantity  (Validity / High)

class TestR02NegativeQuantity(unittest.TestCase):

    def test_pass_positive_quantity(self):
        self.assertFalse(rule_R02_negative_quantity(valid_record(Quantity="6")))

    def test_fail_negative_quantity(self):
        self.assertTrue(rule_R02_negative_quantity(valid_record(Quantity="-3")))

    def test_fail_zero_quantity(self):
        self.assertTrue(rule_R02_negative_quantity(valid_record(Quantity="0")))

    def test_fail_non_numeric_quantity(self):
        self.assertTrue(rule_R02_negative_quantity(valid_record(Quantity="abc")))



# R03 — Invalid UnitPrice ≤ 0  (Validity / High)

class TestR03InvalidUnitPrice(unittest.TestCase):

    def test_pass_valid_price(self):
        self.assertFalse(rule_R03_invalid_unit_price(valid_record(UnitPrice="2.55")))

    def test_fail_zero_price(self):
        self.assertTrue(rule_R03_invalid_unit_price(valid_record(UnitPrice="0")))

    def test_fail_negative_price(self):
        self.assertTrue(rule_R03_invalid_unit_price(valid_record(UnitPrice="-1.5")))

    def test_fail_non_numeric_price(self):
        self.assertTrue(rule_R03_invalid_unit_price(valid_record(UnitPrice="N/A")))



# R04 — Future InvoiceDate  (Timeliness / Medium)

class TestR04FutureInvoiceDate(unittest.TestCase):

    def test_pass_past_date(self):
        self.assertFalse(rule_R04_future_invoice_date(
            valid_record(InvoiceDate="2010-12-01 08:26:00")))

    def test_fail_future_date(self):
        future = (datetime.utcnow() + timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
        self.assertTrue(rule_R04_future_invoice_date(
            valid_record(InvoiceDate=future)))

    def test_pass_missing_date_no_flag(self):
        # Missing date is not flagged by R04 (separate completeness concern)
        self.assertFalse(rule_R04_future_invoice_date(valid_record(InvoiceDate="")))



# R05 — Invalid Country  (Consistency / Medium)

class TestR05InvalidCountry(unittest.TestCase):

    def test_pass_valid_country(self):
        self.assertFalse(rule_R05_invalid_country(valid_record(Country="United Kingdom")))

    def test_fail_unknown_country(self):
        self.assertTrue(rule_R05_invalid_country(valid_record(Country="Atlantis")))

    def test_fail_empty_country(self):
        self.assertTrue(rule_R05_invalid_country(valid_record(Country="")))

    def test_pass_eire(self):
        self.assertFalse(rule_R05_invalid_country(valid_record(Country="EIRE")))



# R06 — Missing StockCode  (Completeness / High)

class TestR06MissingStockCode(unittest.TestCase):

    def test_pass_valid_stock_code(self):
        self.assertFalse(rule_R06_missing_stock_code(valid_record(StockCode="85123A")))

    def test_fail_empty_stock_code(self):
        self.assertTrue(rule_R06_missing_stock_code(valid_record(StockCode="")))

    def test_fail_nan_stock_code(self):
        self.assertTrue(rule_R06_missing_stock_code(valid_record(StockCode="nan")))

    def test_fail_missing_key(self):
        rec = valid_record()
        del rec["StockCode"]
        self.assertTrue(rule_R06_missing_stock_code(rec))



# R07 — Missing Description  (Completeness / Low)

class TestR07MissingDescription(unittest.TestCase):

    def test_pass_valid_description(self):
        self.assertFalse(rule_R07_missing_description(
            valid_record(Description="WHITE HANGING HEART T-LIGHT HOLDER")))

    def test_fail_empty_description(self):
        self.assertTrue(rule_R07_missing_description(valid_record(Description="")))

    def test_fail_nan_description(self):
        self.assertTrue(rule_R07_missing_description(valid_record(Description="nan")))

    def test_fail_missing_key(self):
        rec = valid_record()
        del rec["Description"]
        self.assertTrue(rule_R07_missing_description(rec))



# R08 — Invalid InvoiceNo Format  (Validity / Medium)

class TestR08InvalidInvoiceFormat(unittest.TestCase):

    def test_pass_numeric_invoice(self):
        self.assertFalse(rule_R08_invalid_invoice_format(valid_record(InvoiceNo="536365")))

    def test_pass_cancellation_invoice(self):
        self.assertFalse(rule_R08_invalid_invoice_format(valid_record(InvoiceNo="C536379")))

    def test_fail_alpha_invoice(self):
        self.assertTrue(rule_R08_invalid_invoice_format(valid_record(InvoiceNo="ABC123")))

    def test_fail_special_chars(self):
        self.assertTrue(rule_R08_invalid_invoice_format(valid_record(InvoiceNo="536-365")))

    def test_fail_empty_invoice(self):
        self.assertTrue(rule_R08_invalid_invoice_format(valid_record(InvoiceNo="")))



# R09 — Cancelled Invoice with Positive Quantity  (Consistency / High)

class TestR09CancelledPositiveQty(unittest.TestCase):

    def test_pass_normal_invoice_positive_qty(self):
        self.assertFalse(rule_R09_cancelled_positive_qty(
            valid_record(InvoiceNo="536365", Quantity="6")))

    def test_pass_cancelled_invoice_negative_qty(self):
        # Cancelled with negative quantity is correct behaviour
        self.assertFalse(rule_R09_cancelled_positive_qty(
            valid_record(InvoiceNo="C536379", Quantity="-6")))

    def test_fail_cancelled_invoice_positive_qty(self):
        self.assertTrue(rule_R09_cancelled_positive_qty(
            valid_record(InvoiceNo="C536379", Quantity="6")))

    def test_pass_cancelled_zero_qty(self):
        # Zero quantity on a cancellation is not flagged by R09
        self.assertFalse(rule_R09_cancelled_positive_qty(
            valid_record(InvoiceNo="C536379", Quantity="0")))



# R10 — Duplicate InvoiceNo + StockCode  (Uniqueness / Medium)

class TestR10DuplicateInvoiceSKU(unittest.TestCase):

    def setUp(self):
        # Clear the global dedup set before each test
        _seen_invoice_sku.clear()

    def test_pass_first_occurrence(self):
        self.assertFalse(rule_R10_duplicate_invoice_sku(
            valid_record(InvoiceNo="536365", StockCode="85123A")))

    def test_fail_second_occurrence(self):
        rule_R10_duplicate_invoice_sku(valid_record(InvoiceNo="536365", StockCode="85123A"))
        self.assertTrue(rule_R10_duplicate_invoice_sku(
            valid_record(InvoiceNo="536365", StockCode="85123A")))

    def test_pass_different_sku_same_invoice(self):
        rule_R10_duplicate_invoice_sku(valid_record(InvoiceNo="536365", StockCode="85123A"))
        self.assertFalse(rule_R10_duplicate_invoice_sku(
            valid_record(InvoiceNo="536365", StockCode="71053")))

    def test_pass_same_sku_different_invoice(self):
        rule_R10_duplicate_invoice_sku(valid_record(InvoiceNo="536365", StockCode="85123A"))
        self.assertFalse(rule_R10_duplicate_invoice_sku(
            valid_record(InvoiceNo="536366", StockCode="85123A")))



# R11 — UnitPrice Outlier > 10,000  (Accuracy / Medium)

class TestR11UnitPriceOutlier(unittest.TestCase):

    def test_pass_normal_price(self):
        self.assertFalse(rule_R11_unit_price_outlier(valid_record(UnitPrice="2.55")))

    def test_pass_price_at_threshold(self):
        self.assertFalse(rule_R11_unit_price_outlier(valid_record(UnitPrice="10000")))

    def test_fail_price_above_threshold(self):
        self.assertTrue(rule_R11_unit_price_outlier(valid_record(UnitPrice="10000.01")))

    def test_fail_extreme_price(self):
        self.assertTrue(rule_R11_unit_price_outlier(valid_record(UnitPrice="99999")))

    def test_pass_non_numeric_no_crash(self):
        # Unparseable price → rule skips (returns False), R03 handles it
        self.assertFalse(rule_R11_unit_price_outlier(valid_record(UnitPrice="N/A")))



# R12 — Stream Lag > 60 seconds  (Timeliness / Medium)

class TestR12StreamLag(unittest.TestCase):

    def test_pass_recent_produced_at(self):
        now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
        self.assertFalse(rule_R12_stream_lag(valid_record(produced_at=now)))

    def test_fail_old_produced_at(self):
        old = (datetime.utcnow() - timedelta(seconds=120)).strftime("%Y-%m-%d %H:%M:%S")
        self.assertTrue(rule_R12_stream_lag(valid_record(produced_at=old)))

    def test_pass_missing_produced_at_no_flag(self):
        # Missing field → rule skips gracefully
        self.assertFalse(rule_R12_stream_lag(valid_record(produced_at="")))

    def test_pass_exactly_at_threshold(self):
        borderline = (datetime.utcnow() - timedelta(seconds=59)).strftime("%Y-%m-%d %H:%M:%S")
        self.assertFalse(rule_R12_stream_lag(valid_record(produced_at=borderline)))



# Integration: check_quality() orchestration

class TestCheckQualityIntegration(unittest.TestCase):

    def setUp(self):
        _seen_invoice_sku.clear()

    def test_clean_record_returns_empty_list(self):
        violations = check_quality(valid_record())
        self.assertEqual(violations, [])

    def test_multiple_violations_returned(self):
        # Missing CustomerID (R01) + negative Quantity (R02)
        bad = valid_record(CustomerID="", Quantity="-1")
        violations = check_quality(bad)
        rule_ids = [v[0] for v in violations]
        self.assertIn("R01", rule_ids)
        self.assertIn("R02", rule_ids)

    def test_returns_list_of_tuples(self):
        bad = valid_record(CustomerID="nan")
        violations = check_quality(bad)
        self.assertIsInstance(violations, list)
        self.assertIsInstance(violations[0], tuple)
        self.assertEqual(len(violations[0]), 2)   # (rule_id, reason)

    def test_cancelled_invoice_inconsistency(self):
        bad = valid_record(InvoiceNo="C123456", Quantity="5")
        violations = check_quality(bad)
        rule_ids = [v[0] for v in violations]
        self.assertIn("R09", rule_ids)

    def test_outlier_price_flagged(self):
        bad = valid_record(UnitPrice="15000")
        violations = check_quality(bad)
        rule_ids = [v[0] for v in violations]
        self.assertIn("R11", rule_ids)


if __name__ == "__main__":
    unittest.main(verbosity=2)