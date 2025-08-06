# -*- coding: utf-8 -*-
# src/utils/settings.py

import yaml
from pathlib import Path
from typing import Any, Dict

# Path to the YAML configuration file
CONFIG_FILE_PATH = Path(__file__).parent.parent.parent / "config/constants.yaml"

def load_config(config_path: Path = CONFIG_FILE_PATH) -> Dict[str, Any]:
    """
    Loads configurations from a YAML file.

    Args:
        config_path (Path): The path to the configuration file.

    Returns:
        Dict[str, Any]: A dictionary containing the configurations.
        
    Raises:
        FileNotFoundError: If the configuration file is not found.
        ValueError: If there is an error parsing the YAML file.
    """
    try:
        with open(config_path, "r", encoding="utf-8") as f:
            return yaml.safe_load(f)
    except FileNotFoundError:
        raise FileNotFoundError(f"Configuration file not found at: {config_path}")
    except yaml.YAMLError as e:
        raise ValueError(f"Error parsing the YAML file: {e}")

# Load configurations from the YAML file
_config = load_config()

# Constants loaded from the configuration file (dictionary)
PATHS = _config.get("paths", {})
TRANSFORMATIONS = _config.get("transformations", {})
API = _config.get("api", {})


# --- Path Constants ---
BRONZE_PATH = PATHS.get("bronze")
SILVER_PATH = PATHS.get("silver")
GOLD_PATH = PATHS.get("gold")

# --- Transformation Constants ---
COLUMNS_TO_DROP = TRANSFORMATIONS.get("columns_to_drop", [])
RENAME_MAPPING = TRANSFORMATIONS.get("rename_mapping", {})
# Load the data type schema for the Silver layer
DATA_TYPES = TRANSFORMATIONS.get("data_types", {})

# --- API Constants ---
API_BASE_URL = API.get("base_url")
API_TIMEOUT = API.get("timeout_seconds", 30)
API_PER_PAGE = API.get("per_page", 200)
