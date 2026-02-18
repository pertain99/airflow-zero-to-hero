"""tests/test_sales_transforms.py — Unit tests for business logic."""
import pytest
from datetime import datetime
from sales_transforms import clean_sales_records, calculate_tax, categorize_sale

class TestCalculateTax:
    def test_nyc_tax(self): assert calculate_tax(100.00, "nyc") == 8.88
    def test_la_tax(self): assert calculate_tax(100.00, "la") == 9.50
    def test_chicago_tax(self): assert calculate_tax(100.00, "chicago") == 10.25
    def test_unknown_region(self): assert calculate_tax(100.00, "narnia") == 7.00
    def test_zero_amount(self): assert calculate_tax(0, "nyc") == 0.00

class TestCategorizeSale:
    def test_high_value(self): assert categorize_sale(15000) == "high_value"
    def test_medium_value(self): assert categorize_sale(5000) == "medium_value"
    def test_standard(self): assert categorize_sale(500) == "standard"
    def test_boundary_high(self): assert categorize_sale(10000) == "medium_value"
    def test_boundary_medium(self): assert categorize_sale(1000) == "standard"

class TestCleanSalesRecords:
    def _make_record(self, amount=100, exchange_rate=1.0, region="nyc"):
        return {"amount": amount, "exchange_rate": exchange_rate,
                "tax_region": region, "date": datetime(2024, 6, 15)}

    def test_removes_zero_amount(self): assert clean_sales_records([self._make_record(amount=0)]) == []
    def test_removes_negative(self): assert clean_sales_records([self._make_record(amount=-50)]) == []
    def test_keeps_positive(self): assert len(clean_sales_records([self._make_record(amount=100)])) == 1
    def test_calculates_usd(self):
        result = clean_sales_records([self._make_record(amount=100, exchange_rate=1.35)])
        assert result[0]["amount_usd"] == 135.0
    def test_empty_list(self): assert clean_sales_records([]) == []
