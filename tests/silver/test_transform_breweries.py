# -*- coding: utf-8 -*-
# tests/silver/test_transform_breweries.py

import os
import sys
import pytest
import json
from pyspark.sql import SparkSession, Row
from pyspark.sql.types import DoubleType, TimestampType
from unittest.mock import patch

# Add the root directory to sys.path to allow for module imports
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../')))

from src.silver.transform_breweries import (
    _find_latest_input_path,
    _transform_data,
    _deduplicate_data,
    run_silver_transformation_job
)

# --- Fixtures ---

@pytest.fixture(scope="session")
def spark_session():
    """Fixture to create a Spark session for all tests in the module."""
    session = (
        SparkSession.builder
        .master("local[*]")
        .appName("SilverLayerTests")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()

@pytest.fixture
def mock_settings():
    """Fixture to mock the transformation settings."""
    with patch('src.silver.transform_breweries.settings') as mock:
        mock.COLUMNS_TO_DROP = ["address_2", "address_3"]
        mock.RENAME_MAPPING = {"state_province": "state_full_name", "postal_code": "zip_code"}
        mock.DATA_TYPES = {
            "id": "string",
            "name": "string",
            "longitude": "double",
            "latitude": "double",
            "state": "string"
        }
        yield mock

# --- Tests for Helper Functions ---

def test_find_latest_input_path(tmp_path):
    """
    Tests if the function correctly finds the most recent partition directory.
    """
    bronze_path = tmp_path / "bronze"
    # Create example partition directories
    (bronze_path / "load_date=2023-01-01").mkdir(parents=True)
    (bronze_path / "load_date=2023-01-03").mkdir(parents=True)
    (bronze_path / "load_date=2023-01-02").mkdir(parents=True)
    (bronze_path / "load_date=2023-01-03" / "data.json").touch()

    latest_path = _find_latest_input_path(str(bronze_path))
    
    assert latest_path == str(bronze_path / "load_date=2023-01-03" / "data.json")

def test_find_latest_input_path_not_found(tmp_path):
    """
    Tests if the function raises FileNotFoundError when the base directory does not exist.
    """
    with pytest.raises(FileNotFoundError):
        _find_latest_input_path(str(tmp_path / "non_existent"))

def test_find_latest_input_path_no_partitions(tmp_path):
    """
    Tests if the function raises FileNotFoundError when the directory is empty.
    """
    bronze_path = tmp_path / "bronze"
    bronze_path.mkdir()

    with pytest.raises(FileNotFoundError, match="No partition directories found"):
        _find_latest_input_path(str(bronze_path))

def test_transform_data(spark_session, mock_settings):
    """
    Tests the `_transform_data` function for all transformations.
    """
    # Raw input data (Bronze layer)
    raw_data = [
        Row(id="1", name="  Brewery A  ", address_2="drop", address_3="drop", state_province="California", postal_code="12345", longitude="-122.4", latitude="37.7"),
        Row(id="2", name="Brewery B", address_2=None, address_3=None, state_province="New York", postal_code="67890", longitude="-74.0", latitude="40.7")
    ]
    bronze_df = spark_session.createDataFrame(raw_data)

    silver_df = _transform_data(bronze_df)
    
    # Verify schema
    assert "address_2" not in silver_df.columns
    assert "state_full_name" in silver_df.columns
    assert "transformation_timestamp_utc" in silver_df.columns
    
    # Verify data types
    assert isinstance(silver_df.schema["longitude"].dataType, DoubleType)
    assert isinstance(silver_df.schema["transformation_timestamp_utc"].dataType, TimestampType)

    result = silver_df.collect()
    
    # Verify trimming and renaming
    assert result[0]["name"] == "Brewery A"
    assert result[0]["state_full_name"] == "California"

def test_deduplicate_data(spark_session):
    """
    Tests that the `_deduplicate_data` function correctly removes duplicate rows.
    """
    # Input data with a duplicate entry
    data_with_duplicates = [
        Row(id=1, name="Brewery A"),
        Row(id=2, name="Brewery B"),
        Row(id=1, name="Brewery A")  # Duplicate
    ]
    df = spark_session.createDataFrame(data_with_duplicates)

    deduplicated_df = _deduplicate_data(df)

    assert df.count() == 3
    assert deduplicated_df.count() == 2

# --- Integration Test for the Main Job ---

@patch('src.silver.transform_breweries._create_spark_session')
@patch('src.silver.transform_breweries._find_latest_input_path')
def test_run_silver_transformation_job(mock_find_path, mock_create_spark, spark_session, tmp_path):
    """
    Tests the full execution of the Silver transformation job.
    """
    # Setup mock paths and settings
    bronze_path = tmp_path / "bronze"
    silver_path = tmp_path / "silver"
    input_json_path = bronze_path / "data.json"
    
    mock_find_path.return_value = str(input_json_path)
    mock_create_spark.return_value = spark_session
    
    # Create dummy input data
    raw_data = [
        {"id": "1", "name": "Brewery A", "state": "CA"},
        {"id": "2", "name": "Brewery B", "state": "NY"},
        {"id": "1", "name": "Brewery A", "state": "CA"} # Duplicate
    ]
    bronze_path.mkdir()
    with open(input_json_path, 'w') as f:
        json.dump(raw_data, f)

    # Mock the settings used within the job
    with patch('src.silver.transform_breweries.settings') as mock_sets:
        mock_sets.BRONZE_PATH = str(bronze_path)
        mock_sets.SILVER_PATH = str(silver_path)
        # Define minimal settings for the test
        mock_sets.COLUMNS_TO_DROP = []
        mock_sets.RENAME_MAPPING = {}
        mock_sets.DATA_TYPES = {"id": "string", "name": "string", "state": "string"}

        # Run the job
        run_silver_transformation_job()

    # Verify the output
    assert os.path.exists(silver_path)
    # Read the output Parquet file (partitioned by state)
    result_df = spark_session.read.parquet(str(silver_path))
    
    assert result_df.count() == 2  # Deduplication should have run
    assert "transformation_timestamp_utc" in result_df.columns
    # Check if data is partitioned by state
    assert os.path.exists(silver_path / "state=CA")
    assert os.path.exists(silver_path / "state=NY")