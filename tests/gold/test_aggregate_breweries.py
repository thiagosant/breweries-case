# -*- coding: utf-8 -*-
# tests/gold/test_aggregate_breweries.py

import os
import pytest
import logging
from pyspark.sql import SparkSession, Row
from unittest.mock import patch, MagicMock

# Add the root directory to sys.path
import sys
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../')))


# --- Fixtures ---

@pytest.fixture(scope="module")
def spark_session():
    """Fixture to create a Spark session for the entire test module."""
    session = (
        SparkSession.builder
        .master("local[*]")
        .appName("GoldLayerTests")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()

@pytest.fixture
def mock_settings(tmp_path):
    """Fixture to mock the Silver and Gold layer paths."""
    with patch('src.gold.aggregate_breweries.settings') as mock:
        mock.SILVER_PATH = str(tmp_path / "silver")
        mock.GOLD_PATH = str(tmp_path / "gold")
        os.makedirs(mock.SILVER_PATH, exist_ok=True)
        yield mock

# --- Tests for Helper Functions ---

def test_aggregate_breweries_by_state_and_type(spark_session):
    """
    Tests that the aggregation correctly counts breweries by state and type.
    """
    from src.gold.aggregate_breweries import _aggregate_breweries_by_state_and_type
    
    # Input data (Silver layer)
    silver_data = [
        Row(state="California", brewery_type="micro"),
        Row(state="California", brewery_type="micro"),
        Row(state="California", brewery_type="large"),
        Row(state="Oregon", brewery_type="micro"),
    ]
    silver_df = spark_session.createDataFrame(silver_data)

    gold_df = _aggregate_breweries_by_state_and_type(silver_df)
    
    result = gold_df.collect()
    result_dict = {(row.state, row.brewery_type): row.brewery_count for row in result}

    assert gold_df.count() == 3
    assert "brewery_count" in gold_df.columns
    assert result_dict[("California", "micro")] == 2
    assert result_dict[("California", "large")] == 1
    assert result_dict[("Oregon", "micro")] == 1

def test_read_silver_data(spark_session, tmp_path):
    """
    Tests reading Parquet data from the Silver layer.
    """
    from src.gold.aggregate_breweries import _read_silver_data
    
    silver_path = tmp_path / "silver"
    
    test_data = [Row(id="1", name="Test Brew")]
    df = spark_session.createDataFrame(test_data)
    df.write.mode("overwrite").parquet(str(silver_path))

    read_df = _read_silver_data(spark_session, str(silver_path))
    
    assert read_df is not None
    assert read_df.count() == 1

def test_read_silver_data_path_not_found(spark_session, caplog):
    """
    Tests that the read function returns None when the path does not exist.
    """
    from src.gold.aggregate_breweries import _read_silver_data
    
    caplog.set_level(logging.ERROR)
    
    non_existent_path = "/tmp/non_existent_silver"
    result_df = _read_silver_data(spark_session, non_existent_path)
    
    assert result_df is None
    assert f"Source path does not exist: {non_existent_path}" in caplog.text

def test_clean_output_directory(tmp_path):
    """
    Tests that the output directory is removed correctly.
    """
    from src.gold.aggregate_breweries import _clean_output_directory
    
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    (output_dir / "test_file.txt").touch()

    _clean_output_directory(str(output_dir))
    
    assert not os.path.exists(output_dir)

# --- Integration Test for the Main Job ---

@patch('src.gold.aggregate_breweries._create_spark_session')
def test_run_gold_aggregation_job_success(mock_create_spark, spark_session, mock_settings):
    """
    Tests the full execution of the Gold aggregation job.
    """
    from src.gold.aggregate_breweries import run_gold_aggregation_job

    mock_create_spark.return_value = spark_session
    
    # The job calls spark.stop(), so we mock it to prevent the test session from closing.
    spark_session.stop = MagicMock()
    
    # Prepare input data in the mocked Silver path
    silver_data = [
        Row(state="Texas", brewery_type="micro"),
        Row(state="Texas", brewery_type="large"),
        Row(state="Texas", brewery_type="micro"),
    ]
    silver_df = spark_session.createDataFrame(silver_data)
    silver_df.write.mode("overwrite").parquet(mock_settings.SILVER_PATH)

    # Run the job
    run_gold_aggregation_job()

    # Verify the output in the mocked Gold path
    gold_df = spark_session.read.parquet(mock_settings.GOLD_PATH)
    result = gold_df.orderBy("brewery_type").collect()

    assert gold_df.count() == 2
    assert result[0].brewery_type == "large" and result[0].brewery_count == 1
    assert result[1].brewery_type == "micro" and result[1].brewery_count == 2