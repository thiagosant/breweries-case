# -*- coding: utf-8 -*-
# src/bronze/extract_breweries.py

import os
import sys
import requests
import json
import shutil
from datetime import datetime
import time
import logging
from typing import List, Dict, Any
from src.utils.logging_config import setup_logging
from src.utils import settings

# --- Constants ---
API_RETRY_DELAY_SECONDS = 5
API_REQUEST_DELAY_SECONDS = 0.1
API_REQUEST_TRIES = 3

# --- Logging Configuration ---
setup_logging()
logger = logging.getLogger(__name__)


def _setup_output_directory(path: str) -> None:
    """
    Ensures the output directory is clean for an idempotent run.

    If the directory exists, it is removed and recreated. This prevents
    data duplication from previous runs on the same day.

    Args:
        path (str): The path to the output directory.

    Raises:
        OSError: If there is a critical issue with filesystem operations.
    """
    try:
        if os.path.exists(path):
            logger.warning(f"Output directory '{path}' already exists. Removing it for a clean run.")
            shutil.rmtree(path)
        
        logger.info(f"Creating output directory: {path}")
        os.makedirs(path)
    except OSError as e:
        logger.critical(f"Failed to set up output directory at '{path}': {e}", exc_info=True)
        raise


def _fetch_all_brewery_data() -> List[Dict[str, Any]]:
    """
    Fetches all brewery records by paginating through the API.

    Handles API errors, including HTTP errors (with retries) and connection issues.

    Returns:
        List[Dict[str, Any]]: A list of all brewery records fetched from the API.
    """
    all_breweries = []
    page = 1
    tries = 0
    while True:
        params = {"page": page, "per_page": settings.API_PER_PAGE}
        try:
            logger.info(f"Fetching data from page {page}...")
            response = requests.get(
                settings.API_BASE_URL,
                params=params,
                timeout=settings.API_TIMEOUT
            )
            response.raise_for_status()

            data = response.json()
            if not data:
                logger.info("Reached the last page. No more data to fetch.")
                break

            all_breweries.extend(data)
            logger.info(f"Fetched {len(data)} records from page {page}. Total records: {len(all_breweries)}.")
            
            page += 1
            time.sleep(API_REQUEST_DELAY_SECONDS)

        except requests.exceptions.HTTPError as e:
            logger.error(
                f"HTTP error on page {page}: {e}. Retrying in {API_RETRY_DELAY_SECONDS} seconds...",
                exc_info=True
            )
            time.sleep(API_RETRY_DELAY_SECONDS)
            tries += 1
            if tries >= API_REQUEST_TRIES:
                logger.critical(f"Failed to fetch data after {API_REQUEST_TRIES} retries. Stopping extraction.", exc_info=True)
                raise e
            continue # Retry the same page
        
        except requests.exceptions.RequestException as e:
            logger.critical(f"A critical network error occurred: {e}. Stopping extraction.", exc_info=True)
            raise e
            
        except json.JSONDecodeError as e:
            logger.critical(f"Failed to decode JSON response on page {page}: {e}. Stopping extraction.", exc_info=True)
            raise e

    return all_breweries


def _save_data_to_json(data: List[Dict[str, Any]], file_path: str) -> None:
    """
    Saves the provided data to a JSON file.

    Args:
        data (List[Dict[str, Any]]): The list of dictionaries to save.
        file_path (str): The full path to the output JSON file.
    
    Raises:
        IOError: If the file cannot be written.
    """
    if not data:
        logger.warning("No data was extracted. The output file will not be created.")
        return

    try:
        logger.info(f"Saving {len(data)} records to {file_path}...")
        with open(file_path, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=4, ensure_ascii=False)
        logger.info("Data saved successfully.")
    except IOError as e:
        logger.critical(f"Failed to write data to JSON file '{file_path}': {e}", exc_info=True)
        raise


def run_extraction_job():
    """
    Orchestrates the brewery data extraction process from the API to the Bronze layer.
    """
    logger.info("--- Starting Bronze layer extraction job ---")
    try:
        # 1. Define and set up the output directory for idempotency
        load_date = datetime.now().strftime('%Y-%m-%d')
        output_path = os.path.join(settings.BRONZE_PATH, f"load_date={load_date}")
        output_file = os.path.join(output_path, "data.json")
        _setup_output_directory(output_path)

        # 2. Fetch all data from the API
        brewery_data = _fetch_all_brewery_data()

        # 3. Save the fetched data to a JSON file
        _save_data_to_json(brewery_data, output_file)

        logger.info("--- Bronze layer extraction job finished successfully ---")

    except Exception as e:
        logger.critical(f"An unexpected error occurred during the extraction job: {e}", exc_info=True)
        sys.exit(1)

if __name__ == "__main__":
    run_extraction_job()