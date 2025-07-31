import os
import requests
import json
import shutil
from datetime import datetime
import time
import logging
from src.utils.logging_config import setup_logging


# Constants
API_BASE_URL = "https://api.openbrewerydb.org/v1/breweries"
PER_PAGE = 200
BRONZE_BASE_PATH = "data/bronze/breweries"

# Logging setup
setup_logging()
logger = logging.getLogger(__name__)


def extract_breweries_data():
    """
    Extracts data from all pages of the Open Brewery DB API and saves it to a JSON file
    partitioned by the load date.

    The function is idempotent, meaning if it's run multiple times on the same day,
    it will overwrite existing data to ensure only the latest run is kept,
    avoiding duplication.

    It handles network exceptions, HTTP errors, JSON decoding issues, and
    filesystem errors during the operation.
    """
    logger.info("Starting the brewery extraction process...")

    load_date = datetime.now().strftime('%Y-%m-%d')
    output_path = os.path.join(BRONZE_BASE_PATH, f"load_date={load_date}")
    output_file = os.path.join(output_path, "data.json")

    # --- Idempotency Guarantee ---
    try:
        if os.path.exists(output_path):
            logger.warning(f"Existing directory for date {load_date} found. Removing to ensure idempotency.")
            shutil.rmtree(output_path)

        logger.info(f"Creating output directory: {output_path}")
        os.makedirs(output_path)

    except OSError as e:
        logger.critical(f"Critical error while handling filesystem directory: {e}", exc_info=True)
        return

    all_breweries = []
    page = 1

    # --- Pagination Loop ---
    while True:
        params = {"page": page, "per_page": PER_PAGE}

        try:
            logger.info(f"Fetching data from page {page}...")
            response = requests.get(API_BASE_URL, params=params, timeout=30)
            response.raise_for_status()

            data = response.json()

            if not data:
                logger.info("Empty page received. End of extraction.")
                break

            all_breweries.extend(data)
            logger.info(f"Received {len(data)} records. Accumulated total: {len(all_breweries)}.")

            page += 1
            time.sleep(0.1)  # Pause to avoid overloading the API.

        except requests.exceptions.HTTPError as e:
            logger.error(f"HTTP error when accessing the API on page {page}. Retrying in 5 seconds...", exc_info=True)
            time.sleep(5)
            continue  # Retry the same page.

        except requests.exceptions.RequestException as e:
            logger.critical(f"Connection error with the API on page {page}. The process will be stopped.", exc_info=True)
            break

        except json.JSONDecodeError as e:
            logger.critical(f"Failed to decode JSON from the API on page {page}. The process will be stopped.", exc_info=True)
            break

    # --- Data Persistence ---
    if all_breweries:
        try:
            logger.info(f"Saving {len(all_breweries)} records to {output_file}...")
            with open(output_file, 'w', encoding='utf-8') as f:
                json.dump(all_breweries, f, indent=4, ensure_ascii=False)
            logger.info("Data saved successfully!")
        except IOError as e:
            logger.critical(f"Error writing the JSON file: {e}", exc_info=True)
    else:
        logger.warning("No data was extracted. The output file will not be created.")
