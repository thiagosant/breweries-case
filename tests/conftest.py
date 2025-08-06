# -*- coding: utf-8 -*-
# tests/conftest.py

import pytest
import logging
from unittest.mock import patch

@pytest.fixture(autouse=True)
def clean_logging_environment():
    """
    Fixture to automatically reset the logging state before each test.

    This ensures test isolation, especially for those using the `caplog` fixture.
    It works by:
    1. Removing all handlers from the root logger to clear application-specific configs.
    2. Setting the root logger level to DEBUG to ensure messages are captured.
    3. Patching the application's `setup_logging` function to prevent it from
       interfering with the test's logging setup.
    """
    root_logger = logging.getLogger()

    # Remove any handlers configured by the application
    for handler in root_logger.handlers[:]:
        root_logger.removeHandler(handler)

    # Ensure the root logger's level will not block messages
    root_logger.setLevel(logging.DEBUG)

    # Patch the app's logging setup to prevent it from running during tests
    with patch('src.utils.logging_config.setup_logging'):
        yield