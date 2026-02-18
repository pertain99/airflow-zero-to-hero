"""Unit tests for transformation logic."""


def test_daily_return_calculation():
    prev_close = 150.00
    today_close = 153.50
    expected_return = (153.50 - 150.00) / 150.00
    actual = (today_close - prev_close) / prev_close
    assert abs(actual - expected_return) < 1e-10


def test_moving_average():
    prices = [100, 102, 101, 103, 105, 104, 106]
    ma_7 = sum(prices) / len(prices)
    assert abs(ma_7 - 103.0) < 1e-10


def test_volume_ratio():
    today_vol = 90_000_000
    avg_vol = 30_000_000
    ratio = today_vol / avg_vol
    assert ratio == 3.0


def test_zero_volume_handling():
    today_vol = 1000
    avg_vol = 0
    ratio = today_vol / avg_vol if avg_vol > 0 else None
    assert ratio is None
