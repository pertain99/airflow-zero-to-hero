"""Chapter 13: Tests for custom operator."""
import pytest
from unittest.mock import MagicMock, patch

def test_data_quality_all_pass():
    from data_quality_operator import DataQualityOperator
    op = DataQualityOperator(
        task_id="test_quality", conn_id="test_conn",
        checks=[{"name": "row_count", "query": "SELECT COUNT(*) FROM t", "min": 1}])
    mock_hook = MagicMock()
    mock_hook.get_first.return_value = (100,)
    with patch("data_quality_operator.BaseHook.get_hook", return_value=mock_hook):
        result = op.execute({"ds": "2024-01-01"})
    assert result["passed"] == 1
    assert result["failed"] == 0

def test_data_quality_failure():
    from data_quality_operator import DataQualityOperator
    op = DataQualityOperator(
        task_id="test_quality", conn_id="test_conn",
        checks=[{"name": "row_count", "query": "SELECT COUNT(*) FROM t", "min": 100}])
    mock_hook = MagicMock()
    mock_hook.get_first.return_value = (0,)
    with patch("data_quality_operator.BaseHook.get_hook", return_value=mock_hook):
        with pytest.raises(ValueError, match="Quality checks failed"):
            op.execute({"ds": "2024-01-01"})
