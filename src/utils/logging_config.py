# -*- coding: utf-8 -*-
# src/utils/logging_config.py

import logging.config
import os

def setup_logging():
    """
    Loads the logging configuration from a .ini file.
    """
    # The path is relative to the project root
    config_path = os.path.join(
        os.path.dirname(__file__), '..', '..', 'config', 'logging.ini'
    )
    
    normalized_path = os.path.normpath(config_path)

    if os.path.exists(normalized_path):
        logging.config.fileConfig(normalized_path)
    else:
        logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
        logging.warning(f"Configuration file not found at '{normalized_path}'. Using basic configuration.")