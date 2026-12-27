# CDEBite — System Architecture

## 1. Architecture Overview

CDEBite implements a cloud-based, multi-source data engineering platform for the on-demand food delivery domain.

The architecture follows a Medallion data architecture, separating ingestion, data processing and analytical modelling into Bronze, Silver and Gold layers.

The platform integrates PostgreSQL, Amazon S3 Parquet datasets and Google Drive/Sheets, with Amazon S3 serving as the data lake and Amazon Redshift Serverless serving as the analytical warehouse.

Apache Airflow coordinates the processing workflow, while Terraform manages AWS infrastructure provisioning.

## 2. High-Level Architecture

```mermaid
flowchart TD
    subgraph Sources["Data Sources"]
        PG["PostgreSQL"]
        S3SRC["S3 Parquet Datasets"]
        GD["Google Drive / Sheets"]
    end

    subgraph Ingestion["Ingestion Layer"]
        AB["Airbyte"]
        GDConv["Google Drive to Parquet"]
    end

    subgraph Lake["Amazon S3 Data Lake"]
        BR["Bronze Layer"]
        SI["Silver Layer"]
    end

    subgraph Warehouse["Amazon Redshift Serverless"]
        RAW["Raw Schema"]
        STAGE["Raw Stage Schema"]
        GOLD["Analytics Schema"]
    end

    subgraph Transform["Analytics Engineering"]
        DBT["dbt"]
        MART["Dimensional Models and Marts"]
    end

    ORCH["Apache Airflow Orchestration"]

    PG --> AB
    S3SRC --> AB
    GD --> AB
    GD --> GDConv
    GDConv --> BR
    AB --> BR
    BR --> SI
    SI --> STAGE
    STAGE --> RAW
    RAW --> DBT
    DBT --> GOLD
    GOLD --> MART

    ORCH -.-> AB
    ORCH -.-> GDConv
    ORCH -.-> BR
    ORCH -.-> SI
    ORCH -.-> STAGE
    ORCH -.-> DBT
```

## 3. Data Sources

The platform integrates three primary source categories.

| Source | Data format | Ingestion approach |
|---|---|---|
| PostgreSQL | Relational tables | Airbyte |
| Amazon S3 | Parquet | Airbyte |
| Google Drive/Sheets | Spreadsheet data | Airbyte and Parquet conversion |

The source datasets represent operational and analytical activities within a food delivery business, including customers, restaurants, couriers, orders, payments, marketing, refunds, application events and GPS activity.

## 4. Bronze Layer — Data Ingestion

The Bronze layer captures source data and preserves ingested datasets in Amazon S3.

### Components

- Airbyte manages configured source-to-destination synchronization.
- Google Drive datasets are converted into Parquet format.
- S3 stores the ingested datasets.
- Ingestion manifests provide run-level metadata.
- Bronze validation checks the expected ingestion outputs.

### Responsibilities

- Source extraction.
- Initial data preservation.
- Ingestion tracking.
- Dataset availability validation.
- Identification of missing or invalid ingestion outputs.

The Bronze layer prioritises source preservation rather than analytical transformation.

## 5. Silver Layer — Data Processing

The Silver layer processes Bronze datasets using Python and PyArrow.

Its objective is to produce consistent, validated Parquet datasets suitable for warehouse loading.

### Processing responsibilities

- Schema standardisation.
- Column ordering enforcement.
- Data type normalisation.
- Deduplication.
- Primary-key validation.
- Duplicate detection.
- Timestamp precision enforcement.
- Dataset-level quality validation.

The Silver processing implementation also generates a manifest to record the output datasets and processing metadata.

### Data quality controls

The local Python test suite validates selected Silver transformation behaviours and schema contracts.

The checks cover:
- GPS deduplication.
- App event deduplication.
- Support/refund identifier normalisation.
- Duplicate and primary-key validation.
- Exact column ordering.
- Timestamp precision.

## 6. Gold Layer — Amazon Redshift and dbt

Amazon Redshift Serverless provides the analytical warehouse.

The warehouse separates raw loaded datasets from transformed analytical models.

### 6.1 Raw schema

The `raw` schema contains the 12 datasets loaded from the Silver layer.

The Redshift loading process:
1. Creates run-specific staging tables in `raw_stage`.
2. Loads Silver Parquet datasets into staging.
3. Validates staged row counts.
4. Replaces target data through a controlled transaction.
5. Adds a common `load_time` timestamp to the raw datasets.
6. Removes staging tables after successful loading.

The `raw_stage` schema is retained for future loading operations.

### 6.2 dbt transformation layers

dbt manages transformations within the Redshift warehouse.

The dbt project is organised into:

| Model layer | Responsibility |
|---|---|
| Staging | Standardises and prepares source tables |
| Intermediate | Combines, enriches and aggregates business data |
| Marts | Produces dimensional models and analytical outputs |

### 6.3 Analytical models

The analytical layer contains dimensions, facts and business marts covering:

- Customers.
- Restaurants.
- Couriers.
- Campaigns.
- Orders.
- Order items.
- Payments.
- Refunds.
- Courier shifts.
- Driver GPS activity.
- Application events.
- Restaurant performance.
- Courier performance.
- Order profitability.
- Marketing funnel performance.
- Payment performance.

The 19 table models and 22 views were successfully built in the verified development run.

## 7. Workflow Orchestration

Apache Airflow coordinates the end-to-end workflow through the DAG:

`cdebite_bronze_ingestion`

The workflow consists of eight tasks:

| Task | Responsibility |
|---|---|
| `sync_postgres` | Synchronises PostgreSQL data |
| `sync_google_drive` | Synchronises Google Drive data |
| `convert_google_drive_to_parquet` | Converts spreadsheet data into Parquet |
| `sync_s3_parquet` | Synchronises S3 Parquet datasets |
| `validate_bronze` | Validates Bronze ingestion outputs |
| `process_silver` | Processes and validates Silver datasets |
| `load_redshift` | Loads Silver datasets into Redshift |
| `run_dbt_build` | Executes dbt transformations and tests |

Airflow provides task dependency management, execution monitoring and retry handling.

## 8. Infrastructure Architecture

Terraform manages the AWS infrastructure.

The project includes infrastructure configuration for:

- Amazon S3.
- Amazon Redshift Serverless.
- IAM roles and permissions.
- Networking.
- Supporting compute resources.

The development warehouse is hosted in AWS region `eu-west-1`.

Infrastructure configuration is maintained under:

`infrastructure/terraform/`

## 9. Security and Access Management

Security is implemented through AWS IAM and environment-specific configuration.

GitHub Actions uses AWS OpenID Connect (OIDC) for identity federation.

The current OIDC workflow validates AWS authentication without embedding long-lived AWS access credentials in the workflow file.

Database and orchestration credentials are supplied through environment configuration.

## 10. Observability and Data Traceability

The platform incorporates several mechanisms for monitoring and traceability:

- Airflow task execution logs.
- Airbyte synchronization history.
- Bronze ingestion manifests.
- Silver processing manifests.
- Redshift staging and loading validation.
- `load_time` columns in raw and analytics tables.
- dbt model execution and test results.

These mechanisms support the identification of pipeline failures and tracking of processed datasets.

## 11. Verified End-to-End Execution

On 27 December 2026, the development pipeline completed successfully.

| Verification | Result |
|---|---:|
| Airflow tasks | 8 successful |
| Silver datasets loaded | 12 |
| Rows loaded into Redshift | 234,961 |
| dbt table models | 19 |
| dbt views | 22 |
| dbt successful operations | 156 |
| Python tests | 6 passed |
| Tables containing `load_time` | 31 |

## 12. Architecture Summary

CDEBite combines multi-source ingestion, cloud object storage, distributed data processing, analytical warehousing and transformation management into one orchestrated data engineering workflow.

The separation of Bronze, Silver and Gold responsibilities provides a structured approach to data preservation, quality enforcement and analytical modelling.

The architecture is designed to support reliable data integration and business intelligence for an on-demand food delivery platform.