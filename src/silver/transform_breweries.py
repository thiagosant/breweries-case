# -*- coding: utf-8 -*-
# src/silver/transform_breweries.py

import os
import logging
import sys
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, trim, current_timestamp
from pyspark.sql.types import (
    StringType, DoubleType, IntegerType, LongType, BooleanType, TimestampType, DataType
)
from typing import Optional

from src.utils.logging_config import setup_logging
from src.utils import settings

# --- Constants ---
SPARK_TYPE_MAP = {
    "string": StringType(),
    "double": DoubleType(),
    "integer": IntegerType(),
    "long": LongType(),
    "boolean": BooleanType(),
    "timestamp": TimestampType()
}

# --- Logging Configuration ---
setup_logging()
logger = logging.getLogger(__name__)


def _create_spark_session(app_name: str = "BreweryBronzeToSilver") -> SparkSession:
    """
    Creates and returns a Spark session configured for the transformation job.
    """
    try:
        logger.info("Creating Spark session...")
        spark_temp_dir = "/tmp/spark-temp"
        os.makedirs(spark_temp_dir, exist_ok=True)

        spark = (
            SparkSession.builder
            .appName(app_name)
            .master("local[*]")
            .config("spark.driver.memory", "2g")
            .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
            .config("spark.local.dir", spark_temp_dir)
            .getOrCreate()
        )
        logger.info("Spark session created successfully.")
        return spark
    except Exception as e:
        logger.critical(f"Failed to create Spark session: {e}", exc_info=True)
        raise


def _find_latest_input_path(base_path: str) -> str:
    """
    Finds the path to the most recent partition in the Bronze data directory.
    """
    logger.info(f"Searching for the latest load directory in: {base_path}")
    try:
        partitions = [d for d in os.listdir(base_path) if os.path.isdir(os.path.join(base_path, d))]
        if not partitions:
            raise FileNotFoundError(f"No partition directories found in '{base_path}'.")

        latest_partition = max(partitions)
        logger.info(f"Latest partition found: {latest_partition}")
        
        return os.path.join(base_path, latest_partition, "data.json")
    except FileNotFoundError:
        logger.error(f"The source directory '{base_path}' was not found or is empty.")
        raise
    except Exception as e:
        logger.error(f"An unexpected error occurred while finding the latest path: {e}", exc_info=True)
        raise


def _transform_data(df: DataFrame) -> DataFrame:
    """
    Applies transformations: drops columns, renames, casts types, and cleans data.
    """
    logger.info("Starting data transformation...")
    
    select_expressions = []
    for old_name in df.columns:
        if old_name in settings.COLUMNS_TO_DROP:
            continue

        new_name = settings.RENAME_MAPPING.get(old_name, old_name)
        target_type_str = settings.DATA_TYPES.get(new_name)
        
        current_col = col(old_name)
        spark_type: Optional[DataType] = None

        if target_type_str:
            spark_type = SPARK_TYPE_MAP.get(target_type_str)
            if spark_type:
                if isinstance(spark_type, StringType):
                    current_col = trim(current_col)
                select_expressions.append(current_col.cast(spark_type).alias(new_name))
            else:
                logger.warning(f"Unsupported type '{target_type_str}' for column '{new_name}'. Skipping type conversion.")
                select_expressions.append(current_col.alias(new_name))
        else:
            logger.warning(f"No data type defined for '{new_name}'. Keeping as is.")
            select_expressions.append(current_col.alias(new_name))
            
    transformed_df = df.select(*select_expressions)
    transformed_df = transformed_df.withColumn("transformation_timestamp_utc", current_timestamp())
            
    logger.info("Data transformation complete.")
    return transformed_df


def _deduplicate_data(df: DataFrame) -> DataFrame:
    """
    Removes duplicate rows and logs the result.
    """
    logger.info("Starting deduplication process...")
    initial_count = df.count()
    
    deduplicated_df = df.dropDuplicates()
    
    final_count = deduplicated_df.count()
    duplicates_removed = initial_count - final_count
    
    logger.info(f"Deduplication complete. Removed {duplicates_removed} duplicate rows.")
    logger.info(f"Count before: {initial_count}, Count after: {final_count}.")
    
    return deduplicated_df


def run_silver_transformation_job():
    """
    Orchestrates the ETL process from the Bronze to the Silver layer.
    """
    logger.info("--- Starting Bronze to Silver transformation job ---")
    spark: Optional[SparkSession] = None
    try:
        # 1. Create a Spark session
        spark = _create_spark_session()
        
        # 2. Find and read the latest Bronze data
        input_json_path = _find_latest_input_path(settings.BRONZE_PATH)
        logger.info(f"Reading JSON data from: {input_json_path}")
        bronze_df = spark.read.option("multiline", "true").json(input_json_path)

        # 3. Apply transformations
        transformed_df = _transform_data(bronze_df)
        
        # 4. Deduplicate data
        silver_df = _deduplicate_data(transformed_df)
        
        logger.info("Schema of the transformed DataFrame:")
        silver_df.printSchema()
        logger.info("Sample of the transformed data:")
        silver_df.show(5, truncate=False)

        # 5. Write data to Silver layer, ensuring idempotency with overwrite mode
        logger.info(f"Saving data to Parquet at: {settings.SILVER_PATH}")
        (silver_df.write
            .mode("overwrite")
            .partitionBy("state")
            .parquet(settings.SILVER_PATH)
        )
        
        logger.info("--- Bronze to Silver transformation job finished successfully ---")

    except FileNotFoundError as e:
        logger.error(f"Input data not found: {e}", exc_info=True)
        sys.exit(1)
    except Exception as e:
        logger.critical(f"An unexpected error occurred during the transformation job: {e}", exc_info=True)
        sys.exit(1)
    finally:
        if spark:
            logger.info("Stopping Spark session.")
            spark.stop()

if __name__ == "__main__":
    run_silver_transformation_job()