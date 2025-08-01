# src/silver/transform_breweries.py

import os
import logging
import shutil
import stat
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, trim, current_timestamp
from pyspark.sql.types import StringType, DoubleType, IntegerType, LongType, BooleanType, TimestampType
import pandas
import pyarrow
from src.utils.logging_config import setup_logging
from src.utils import settings


# Logging setup
setup_logging()
logger = logging.getLogger(__name__)


def create_spark_session(app_name: str = "BreweryBronzeToSilver") -> SparkSession:
    """
    Creates and returns a Spark session with robust configurations for local Windows dev.
    """
    try:
        logger.info("Creating Spark session...")
        
        spark_temp_dir = "C:/spark-temp"
        if not os.path.exists(spark_temp_dir):
            logger.warning(f"Spark temporary directory '{spark_temp_dir}' does not exist. Please create it.")

        spark = (
            SparkSession.builder
            .appName(app_name)
            .master("local[*]")
            .config("spark.driver.memory", "2g")
            .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
            # Disable speculative execution to avoid issues with local development
            .config("spark.speculation", "false")
            # Set the temporary directory for Spark to avoid permission issues on Windows
            .config("spark.local.dir", spark_temp_dir)
            .getOrCreate()
        )
        logger.info("Spark session created successfully.")
        return spark
    except Exception as e:
        logger.critical(f"Failed to create Spark session: {e}", exc_info=True)
        raise


def find_latest_load_date_path(base_path: str) -> str:
    """
    Finds the most recent partition directory (load_date) in the Bronze layer.
    """
    logger.info(f"Searching for the latest load directory in: {base_path}")
    if not os.path.exists(base_path) or not os.listdir(base_path):
        raise FileNotFoundError(f"Bronze layer directory '{base_path}' not found or is empty.")

    partitions = [d for d in os.listdir(base_path) if os.path.isdir(os.path.join(base_path, d))]
    if not partitions:
        raise FileNotFoundError(f"No 'load_date' partition directories found in '{base_path}'.")

    latest_partition = sorted(partitions, reverse=True)[0]
    logger.info(f"Latest partition found: {latest_partition}")
    
    return os.path.join(base_path, latest_partition, "data.json")


def transform_data(df: DataFrame) -> DataFrame:
    """
    Applies a series of transformations to the breweries DataFrame,
    including dropping, renaming, type casting, and adding a timestamp.
    """
    logger.info("Starting data transformation...")
    
    # 1. Drop unnecessary columns
    transformed_df = df.drop(*settings.COLUMNS_TO_DROP)

    # 2. Rename columns based on the provided mapping
    for old_name, new_name in settings.RENAME_MAPPING.items():
        if old_name in transformed_df.columns:
            transformed_df = transformed_df.withColumnRenamed(old_name, new_name)
    
    # 3. Apply data types
    logger.info("Applying schema and data types from settings...")
    spark_type_map = {
        "string": StringType(),
        "double": DoubleType(),
        "integer": IntegerType(),
        "long": LongType(),
        "boolean": BooleanType(),
        "timestamp": TimestampType()
    }

    for column_name, type_string in settings.DATA_TYPES.items():
        if column_name in transformed_df.columns:
            spark_type = spark_type_map.get(type_string)
            if not spark_type:
                logger.warning(f"Unsupported type '{type_string}' for column '{column_name}'. Skipping type cast.")
                continue
            
            # If the type is StringType, trim whitespace
            if isinstance(spark_type, StringType):
                transformed_df = transformed_df.withColumn(column_name, trim(col(column_name)))
            
            # Cast the column to the specified Spark type
            transformed_df = transformed_df.withColumn(column_name, col(column_name).cast(spark_type))
    
    # 4. Add a transformation timestamp
    transformed_df = transformed_df.withColumn("transformation_timestamp_utc", current_timestamp())
            
    logger.info("Data transformation completed.")
    return transformed_df


def handle_remove_readonly(func, path, exc):
    """
    Error handler for shutil.rmtree.

    If the error is due to a read-only file, it changes the file's mode
    and retries the removal. Otherwise, it re-raises the error.
    `exc` is a tuple of (type, value, traceback).
    """
    excvalue = exc[1]
    if func in (os.rmdir, os.remove, os.unlink) and excvalue.errno == 13: # 13 is "Permission Denied"
        logger.warning(f"Permission denied on {path}. Attempting to change permissions and retry.")
        os.chmod(path, stat.S_IRWXU | stat.S_IRWXG | stat.S_IRWXO)  # 0777
        func(path)
    else:
        raise


def clean_output_directory(path: str):
    """
    Removes the output directory if it exists to ensure a clean write.
    Includes a robust error handler for Windows permission issues.
    """
    try:
        if os.path.exists(path):
            logger.warning(f"Output directory '{path}' already exists. Removing it for a clean run.")
            # Attempt to remove the directory and handle read-only files.
            shutil.rmtree(path, onerror=handle_remove_readonly)
            logger.info("Output directory removed successfully.")
    except Exception as e:
        logger.error(f"Error removing directory {path}: {e}", exc_info=True)
        raise


def run_bronze_to_silver_transformation():
    """
    Orchestrates the ETL process from the Bronze to the Silver layer.
    """
    logger.info("--- Starting Bronze to Silver transformation script ---")
    spark = None
    try:
        # Clean the output directory before starting.
        clean_output_directory(settings.SILVER_PATH)

        spark = create_spark_session()
        
        input_json_path = find_latest_load_date_path(settings.BRONZE_PATH)
        
        logger.info(f"Reading JSON data from: {input_json_path}")
        bronze_df = spark.read.option("multiline", "true").json(input_json_path)

        silver_df = transform_data(bronze_df)
        
        logger.info("Transformed DataFrame schema:")
        silver_df.printSchema()
        logger.info("Sample of transformed data:")
        silver_df.show(5, truncate=False)

        # WORKAROUND: Writing with Pandas/PyArrow
        # Using Pandas and PyArrow to write the DataFrame to Parquet format
        logger.warning("Applying Pandas/PyArrow write workaround for local development.")
        
        pandas_df = silver_df.toPandas()
        
        logger.info(f"Saving data with Pandas to: {settings.SILVER_PATH}")
        pandas_df.to_parquet(
            path=settings.SILVER_PATH,
            engine='pyarrow',
            partition_cols=['state']
        )
        
        logger.info("Data successfully saved to the Silver layer using Pandas/PyArrow!")

    except FileNotFoundError as e:
        logger.error(f"File error: {e}", exc_info=True)
    except Exception as e:
        logger.critical(f"An unexpected error occurred during execution: {e}", exc_info=True)
    finally:
        if spark:
            logger.info("Stopping Spark session.")
            spark.stop()

    logger.info("--- Bronze to Silver transformation process finished ---")
