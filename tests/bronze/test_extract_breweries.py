# -*- coding: utf-8 -*-
# tests/bronze/test_extract_breweries.py

import os
import json
import pytest
import requests
import logging
from unittest.mock import patch, MagicMock, call
from datetime import datetime

# Add the root directory to sys.path to allow for 'src' imports
import sys
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '../../')))


# --- Test Data ---

BREWERY_DATA_PAGE_1 = [
    {"id": "5128df48-79fc-4f0f-8b52-d06be54d0cec", "name": "(405) Brewing Co"},
    {"id": "9c5a66c8-cc13-416f-a5d9-0a769c87d318", "name": "(512) Brewing Co"}
]
BREWERY_DATA_PAGE_2 = [
    {"id": "34e8c68b-6146-453f-a4b9-1f6cd99a5ada", "name": "1 of Us Brewing Company"},
    {"id": "6d14b220-8926-4521-8d19-b98a2d6ec3db", "name": "10 Barrel Brewing Co"}
]

# --- Fixtures ---

@pytest.fixture
def mock_settings(tmp_path):
    """Fixture to mock settings, pointing to a temporary directory."""
    bronze_path = tmp_path / "bronze"
    bronze_path.mkdir()
    
    with patch('src.bronze.extract_breweries.settings') as mock:
        mock.BRONZE_PATH = str(bronze_path)
        mock.API_BASE_URL = "http://fakeapi.com/breweries"
        mock.API_PER_PAGE = 2  # Use a small number for tests
        mock.API_TIMEOUT = 5
        yield mock

@pytest.fixture
def mock_requests_get():
    """Fixture to mock requests.get to simulate API responses."""
    with patch('src.bronze.extract_breweries.requests.get') as mock_get:
        yield mock_get

# --- Unit Tests for Helper Functions ---

def test_setup_output_directory_removes_existing(tmp_path, caplog):
    """
    Tests that _setup_output_directory removes an existing directory to ensure idempotency.
    """
    from src.bronze.extract_breweries import _setup_output_directory

    caplog.set_level(logging.WARNING)
    
    # Create a pre-existing directory and file
    existing_dir = tmp_path / "existing"
    existing_dir.mkdir()
    (existing_dir / "old_file.txt").touch()

    _setup_output_directory(str(existing_dir))

    # Check that the warning was logged
    assert f"Output directory '{existing_dir}' already exists. Removing it for a clean run." in caplog.text
    # Check that the directory is now empty (old file is gone)
    assert not os.path.exists(existing_dir / "old_file.txt")


def test_fetch_all_brewery_data_success(mock_settings, mock_requests_get):
    """
    Tests successful data fetching from multiple API pages.
    """
    from src.bronze.extract_breweries import _fetch_all_brewery_data
    
    # Configure mock to simulate API pagination
    mock_requests_get.side_effect = [
        MagicMock(status_code=200, json=lambda: BREWERY_DATA_PAGE_1),
        MagicMock(status_code=200, json=lambda: BREWERY_DATA_PAGE_2),
        MagicMock(status_code=200, json=lambda: [])  # Empty page to end the loop
    ]

    result = _fetch_all_brewery_data()

    expected_calls = [
        call("http://fakeapi.com/breweries", params={"page": 1, "per_page": 2}, timeout=5),
        call("http://fakeapi.com/breweries", params={"page": 2, "per_page": 2}, timeout=5),
        call("http://fakeapi.com/breweries", params={"page": 3, "per_page": 2}, timeout=5),
    ]
    mock_requests_get.assert_has_calls(expected_calls)
    assert result == BREWERY_DATA_PAGE_1 + BREWERY_DATA_PAGE_2
    assert len(result) == 4

def test_fetch_all_brewery_data_http_error(mock_settings, mock_requests_get, caplog):
    """
    Tests HTTP error handling during API fetch. The function should log the error and retry.
    """
    from src.bronze.extract_breweries import _fetch_all_brewery_data
    caplog.set_level(logging.ERROR)
    
    # Simulate an HTTP error on the first call, followed by a successful call
    mock_requests_get.side_effect = [
        MagicMock(status_code=500, raise_for_status=MagicMock(side_effect=requests.exceptions.HTTPError("Server Error"))),
        MagicMock(status_code=200, json=lambda: BREWERY_DATA_PAGE_1),
        MagicMock(status_code=200, json=lambda: [])
    ]
    
    with patch('time.sleep'):  # Mock time.sleep to not slow down tests
        _fetch_all_brewery_data()

    assert "HTTP error on page 1" in caplog.text
    assert mock_requests_get.call_count == 3  # 1 failure + 1 success retry + 1 empty page

def test_fetch_all_brewery_data_connection_error(mock_settings, mock_requests_get, caplog):
    """
    Tests that a connection error stops the execution.
    """
    from src.bronze.extract_breweries import _fetch_all_brewery_data
    
    caplog.set_level(logging.CRITICAL)
    
    # Simulate a connection error
    mock_requests_get.side_effect = requests.exceptions.RequestException("Connection failed")

    with pytest.raises(requests.exceptions.RequestException, match="Connection failed"):
        _fetch_all_brewery_data()

    assert "A critical network error occurred" in caplog.text

def test_save_data_to_json(tmp_path):
    """
    Tests that data is correctly saved to a JSON file.
    """
    from src.bronze.extract_breweries import _save_data_to_json
    
    output_file = tmp_path / "data.json"
    test_data = [{"key": "value"}]

    _save_data_to_json(test_data, str(output_file))

    assert os.path.exists(output_file)
    with open(output_file, 'r') as f:
        saved_data = json.load(f)
    assert saved_data == test_data

def test_save_data_to_json_no_data(tmp_path, caplog):
    """
    Tests that no file is created if the input data is empty.
    """
    from src.bronze.extract_breweries import _save_data_to_json
    
    caplog.set_level(logging.WARNING)
    output_file = tmp_path / "data.json"
    
    _save_data_to_json([], str(output_file))

    assert "No data was extracted. The output file will not be created." in caplog.text
    assert not os.path.exists(output_file)

# --- Integration Test for the Main Job ---

@patch('src.bronze.extract_breweries._setup_output_directory')
@patch('src.bronze.extract_breweries._fetch_all_brewery_data')
@patch('src.bronze.extract_breweries._save_data_to_json')
@patch('src.bronze.extract_breweries.datetime')
def test_run_extraction_job(mock_dt, mock_save, mock_fetch, mock_setup, mock_settings):
    """
    Tests the orchestration of the `run_extraction_job`.
    """
    from src.bronze.extract_breweries import run_extraction_job
    
    # Mock return values for the helper functions
    mock_dt.now.return_value = datetime(2023, 10, 27)
    mock_fetch.return_value = BREWERY_DATA_PAGE_1
    
    # Expected paths
    load_date_str = "2023-10-27"
    expected_path = os.path.join(mock_settings.BRONZE_PATH, f"load_date={load_date_str}")
    expected_file = os.path.join(expected_path, "data.json")

    # Run the job
    run_extraction_job()

    # Assert that the helper functions were called with the correct arguments
    mock_setup.assert_called_once_with(expected_path)
    mock_fetch.assert_called_once()
    mock_save.assert_called_once_with(BREWERY_DATA_PAGE_1, expected_file)