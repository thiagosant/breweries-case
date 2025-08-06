# -*- coding: utf-8 -*-
# dags/brewery_pipeline.py

"""
Brewery Data Pipeline Orchestration DAG.

This DAG orchestrates a data pipeline for brewery information, adhering to a
Medallion Architecture (Bronze, Silver, Gold layers).

- **Bronze Layer**: Extracts raw data from the source API.
- **Silver Layer**: Cleans, transforms, and standardizes the data using Spark.
- **Gold Layer**: Aggregates the transformed data for business intelligence and
  analytics using Spark.

The pipeline is designed to be idempotent and resilient, with retries
configured for each task to ensure robustness.
"""
from __future__ import annotations

import pendulum

from airflow.models.dag import DAG
from airflow.operators.bash import BashOperator
from datetime import timedelta

# --- Constants ---
PROJECT_HOME = "/opt/airflow/breweries-case"
BRONZE_SPARK_SCRIPT_PATH = "src/bronze/extract_breweries.py"
SILVER_SPARK_SCRIPT_PATH = "src/silver/transform_breweries.py"
GOLD_SPARK_SCRIPT_PATH = "src/gold/aggregate_breweries.py"


# --- Default Arguments ---
default_args = {
    "owner": "data_engineering_team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=0.5),
    "execution_timeout": timedelta(minutes=60),
}


# --- DAG Definition ---
with DAG(
    dag_id="brewery_medallion_pipeline",
    default_args=default_args,
    description="Orchestrates the brewery data pipeline from Bronze to Gold.",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 8, 1, tz="UTC"),
    catchup=False,
    tags=["brewery", "medallion", "data-engineering", "spark"],
) as dag:

    # --- Task Definitions ---
    bash_command_template = f"""
    export PYTHONPATH={PROJECT_HOME} && \
    cd {PROJECT_HOME} && 
    """
    # Task for the Bronze Layer: Data Extraction
    task_bronze_extraction = BashOperator(
        task_id="bronze_data_extraction",
        bash_command=bash_command_template + "spark-submit " + BRONZE_SPARK_SCRIPT_PATH,
        doc_md="""
        ### Bronze Layer: Raw Data Extraction

        **Responsibility**: Extracts raw brewery data from the source API and
        lands it in the Bronze data lake.

        - **Source**: OpenBreweryDB API.
        - **Action**: Executes the `extract_breweries.py` script.
        - **Output**: Raw data saved in Parquet format, partitioned by
          `load_date` at `data/bronze/breweries`.
        - **Idempotency**: The extraction is designed to be re-runnable for a
          given day without causing side effects.
        """,
    )

    # Task for the Silver Layer: Data Transformation
    task_silver_transformation = BashOperator(
        task_id="silver_data_transformation",
        bash_command=bash_command_template + "spark-submit " + SILVER_SPARK_SCRIPT_PATH,
        doc_md="""
        ### Silver Layer: Data Cleaning and Transformation

        **Responsibility**: Processes raw data from the Bronze layer to create a
        cleaned, standardized, and enriched dataset.

        - **Source**: Bronze layer data at `data/bronze/breweries`.
        - **Action**: Submits the `transform_breweries.py` Spark job.
        - **Transformations**:
            - Applying correct data types.
            - Renaming columns for business clarity.
            - Removing unnecessary columns.
            - Deduplicating records.
            - Handling null values.
        - **Output**: Transformed data saved in Parquet format at
          `data/silver/breweries`.
        """,
    )

    # Task for the Gold Layer: Data Aggregation
    task_gold_aggregation = BashOperator(
        task_id="gold_data_aggregation",
        bash_command=bash_command_template + "spark-submit " + GOLD_SPARK_SCRIPT_PATH,
        doc_md="""
        ### Gold Layer: Business-Level Aggregation

        **Responsibility**: Creates high-value, aggregated datasets ready for
        analytics and business intelligence reporting.

        - **Source**: Silver layer data at `data/silver/breweries`.
        - **Action**: Submits the `aggregate_breweries.py` Spark job.
        - **Aggregation**: Groups data by brewery type and location to generate
          key business insights.
        - **Output**: Aggregated data saved in Parquet format at
          `data/gold/breweries_by_type_location`.
        """,
    )

    # --- Task Dependencies ---
    # Medallion architecture layers.
    task_bronze_extraction >> task_silver_transformation >> task_gold_aggregation
