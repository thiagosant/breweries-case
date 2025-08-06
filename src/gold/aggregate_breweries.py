# -*- coding: utf-8 -*-
# src/gold/aggregate_breweries.py

import os
import logging
import shutil
import sys
from typing import Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.utils import AnalysisException
from src.utils import settings
from src.utils.logging_config import setup_logging

# --- Logging Configuration ---
setup_logging()
logger = logging.getLogger(__name__)


def _clean_output_directory(path: str):
    """
    Removes the output directory if it exists to ensure a clean, idempotent write.
    """
    try:
        if os.path.exists(path):
            logger.warning(f"Output directory '{path}' already exists. Removing it for a clean run.")
            shutil.rmtree(path)
            logger.info(f"Removed directory: {path}")
    except Exception as e:
        logger.error(f"Error removing directory '{path}': {e}", exc_info=True)
        raise


def _create_spark_session(app_name: str = "BrewerySilverToGold") -> SparkSession:
    """
    Creates and returns a Spark session with Parquet compatibility settings.
    """
    try:
        logger.info("Creating Spark session...")
        spark = (
            SparkSession.builder
            .appName(app_name)
            .master("local[*]")
            # This configuration helps Spark correctly interpret certain INT64 timestamp formats
            # that can be written by other systems like Pandas/PyArrow.
            .config("spark.sql.parquet.int64AsTimestamp.enabled", "true")
            .getOrCreate()
        )
        logger.info("Spark session created successfully.")
        return spark
    except Exception as e:
        logger.critical(f"Failed to create Spark session: {e}", exc_info=True)
        raise


def _read_silver_data(spark: SparkSession, input_path: str) -> Optional[DataFrame]:
    """
    Reads partitioned Parquet data from the Silver layer.
    """
    try:
        logger.info(f"Reading partitioned Parquet data from: {input_path}")
        df = spark.read.parquet(input_path)
        logger.info("Successfully read partitioned data.")
        return df
    except AnalysisException as e:
        # This common Spark error often means the path doesn't exist.
        if "Path does not exist" in str(e):
            logger.error(f"Source path does not exist: {input_path}")
            return None
        logger.error(f"An analysis error occurred while reading from '{input_path}': {e}", exc_info=True)
        raise


def _aggregate_breweries_by_state_and_type(df: DataFrame) -> DataFrame:
    """
    Aggregates data to count breweries by state and type.
    """
    logger.info("Aggregating data by 'state' and 'brewery_type'...")
    
    aggregated_df = (
        df.groupBy("state", "brewery_type")
        .count()
        .withColumnRenamed("count", "brewery_count")
    )
    
    logger.info("Aggregation complete. Renamed 'count' column to 'brewery_count'.")
    return aggregated_df


def _write_gold_data(df: DataFrame, output_path: str) -> None:
    """
    Saves the aggregated DataFrame to the Gold layer as a single Parquet file.
    """
    try:
        logger.info(f"Writing aggregated data to: {output_path}")
        # Coalesce to 1 to write the final aggregated data into a single file
        (
            df.coalesce(1)
            .write
            .mode("overwrite")
            .parquet(output_path)
        )
        logger.info(f"Successfully saved data to the Gold layer at: {output_path}")
    except Exception as e:
        logger.error(f"Failed to save data to the Gold layer: {e}", exc_info=True)
        raise


def run_gold_aggregation_job() -> None:
    """
    Orchestrates the ETL process from the Silver to the Gold layer.
    """
    logger.info("--- Starting Silver to Gold aggregation job ---")
    spark: Optional[SparkSession] = None
    try:
        # 1. Clean the output directory for an idempotent run
        _clean_output_directory(settings.GOLD_PATH)

        # 2. Create a Spark session
        spark = _create_spark_session()
        
        # 3. Read data from the Silver layer
        silver_df = _read_silver_data(spark, settings.SILVER_PATH)
        if silver_df is None:
            raise FileNotFoundError(f"Source data not found or is empty at '{settings.SILVER_PATH}'")

        logger.info("Schema of the data read from Silver layer:")
        silver_df.printSchema()

        # 4. Apply aggregation
        gold_df = _aggregate_breweries_by_state_and_type(silver_df)
        
        logger.info("Sample of aggregated Gold data:")
        gold_df.show(10, truncate=False)

        # 5. Write the result to the Gold layer
        _write_gold_data(gold_df, settings.GOLD_PATH)
        
        logger.info("--- Silver to Gold aggregation job finished successfully ---")

    except (FileNotFoundError, AnalysisException) as e:
        logger.error(f"Job failed due to a data path issue: {e}", exc_info=True)
        sys.exit(1)
    except Exception as e:
        logger.critical(f"An unexpected error occurred during the aggregation job: {e}", exc_info=True)
        sys.exit(1)
    finally:
        if spark:
            logger.info("Stopping Spark session.")
            spark.stop()

if __name__ == "__main__":
    run_gold_aggregation_job()