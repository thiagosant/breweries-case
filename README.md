# Breweries Data Pipeline Project

## 1. Overview

This project implements an ETL (Extract, Transform, Load) data pipeline to process information about breweries from a public API. The pipeline is orchestrated with Apache Airflow and follows a medallion architecture (Bronze, Silver, Gold) to ensure data quality, governance, and maintainability.

The goal is to extract raw data from the API, clean and structure it, and finally, aggregate this data to generate business insights, such as the count of breweries per state.

## 2. Architecture

The pipeline is structured into three main layers, known as the Medallion Architecture:

* **Bronze Layer (Raw Data):** The first stage of the pipeline. Data is extracted from the source (Open Brewery DB API) and stored in its original format (JSON) without significant transformations. This ensures a faithful copy of the source data and allows for future reprocessing without needing to query the API again.
* **Silver Layer (Validated and Cleansed Data):** In this layer, the data from the Bronze layer is transformed. The process includes cleaning (handling null values), normalization (adjusting data types and renaming columns), and enrichment. The result is a more structured dataset ready for analysis.
* **Gold Layer (Aggregated Business Data):** The final layer of the pipeline. Data from the Silver layer is aggregated to create tables or views that meet specific business requirements. In this case, the data is aggregated to count the number of breweries by state, generating a table optimized for reports and dashboards.

## 3. Project Structure

The project is organized as follows to ensure modularity and clarity:
```
.
├── config/
│   ├── constants.yaml      # Application constants and configurations (URLs, paths).
│   └── logging.ini         # Logging configurations.
├── dags/
│   └── brewery_pipeline.py # Airflow DAG definition that orchestrates the pipeline.
├── data/                   # Local directory for data storage (not versioned).
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── src/
│   ├── bronze/
│   │   └── extract_breweries.py # Script to extract data from the API (Bronze Layer).
│   ├── silver/
│   │   └── transform_breweries.py # Script to clean and transform data (Silver Layer).
│   ├── gold/
│   │   └── aggregate_breweries.py # Script to aggregate data (Gold Layer).
│   └── utils/
│       ├── logging_config.py    # Logging configuration module.
│       └── settings.py          # Module to load settings and constants.
├── tests/                  # Unit tests for each pipeline layer.
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── .dockerignore           # Files to be ignored by Docker.
├── .gitignore              # Files to be ignored by Git.
├── docker-compose.yml      # Container orchestration (Airflow).
├── Dockerfile              # Defines the Docker image for the Airflow environment.
└── requirements.txt        # Python project dependencies.
```

## 4. Technologies Used

* **Python:** Main language for developing the ETL scripts.
* **Apache Airflow:** Workflow orchestrator for scheduling and monitoring the pipeline.
* **Docker & Docker Compose:** For creating a consistent and isolated development and production environment.
* **Pytest:** Framework for running unit tests.

## 5. How to Run the Project

### Prerequisites

* [Docker](https://docs.docker.com/get-docker/)
* [Docker Compose](https://docs.docker.com/compose/install/)

> **Note:** This project was developed and tested in a **Linux (Ubuntu)** and **Windows** environment using docker. Running on other operating systems (like macOS) may lead to instability or failures, especially due to dependencies like Apache Spark and how Airflow interacts with the file system.

### Execution Steps

1.  **Clone the Repository:**
    ```bash
    git clone https://github.com/thiagosant/breweries-case.git
    cd breweries-case
    ```

2.  **Initialize the Airflow Environment with Docker Compose:**
    This command will build the Docker image (if it doesn't already exist) and start all Airflow services defined in `docker-compose.yml`.

    ```bash
    docker-compose up -d --build
    ```

3.  **Access the Airflow UI:**
    Open your browser and go to `http://localhost:8080`. The default credentials are:
    * **User:** `airflow`
    * **Password:** `airflow`

4.  **Enable and Run the DAG:**
    * In the Airflow interface, you will find the `brewery_data_pipeline` DAG.
    * Enable the DAG by clicking the toggle button to the left of the DAG name.
    * To start a manual run, click the "Play" button (Trigger DAG) on the right.

5.  **Check the Output Data:**
    After a successful DAG run, the processed Parquet files will be available in their respective directories inside the `data/` folder (created at the project root).

## 6. Running the Tests

To ensure the quality and expected behavior of each pipeline stage, you can run the unit tests.

1.  **Access the Airflow Scheduler Container:**
    ```bash
    docker-compose exec airflow-scheduler bash
    ```

2.  **Run Pytest:**
    Inside the container, run the following command at the project root (`/opt/airflow/breweries-case`):
    ```bash
    pytest
    ```

## 7. Idempotency and Maintainability

* **Idempotency:** The pipeline is designed to be idempotent. On each run, data is read from the previous layer, processed, and saved to the current layer, overwriting the data from the previous run. Partitioning by processing date (`dt_processamento`) ensures that each run is self-contained and that reprocessing a specific day does not affect others.
* **Maintainability:** The clear separation of responsibilities between layers, the use of configuration files, the modularization of code in `src/utils`, and the presence of unit tests facilitate the maintenance and evolution of the project. Any change in a business rule can be applied to the corresponding layer with minimal impact on other parts of the pipeline.
