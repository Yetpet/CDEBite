# CDEBite — End-to-End Data Engineering Platform

## 1. Project Overview

CDEBite is an end-to-end data engineering capstone project that builds a unified, multi-source data ingestion and analytics platform for the on-demand food delivery domain.

The platform integrates operational data from PostgreSQL, behavioural and operational Parquet datasets stored in Amazon S3, and business datasets maintained in Google Drive/Sheets. It processes and standardises these sources through a Medallion Architecture before loading them into Amazon Redshift for analytical modelling and reporting.

The solution demonstrates infrastructure provisioning, data ingestion, data quality validation, transformation, orchestration, warehouse loading and analytics engineering.

## 2. Project Objectives

- Integrate data from multiple heterogeneous sources.
- Automate ingestion and processing workflows.
- Implement Bronze, Silver and Gold data layers.
- Apply schema enforcement, deduplication and data quality checks.
- Provision cloud infrastructure using Terraform.
- Orchestrate pipeline execution with Apache Airflow.
- Build dimensional models and analytical marts using dbt.
- Maintain traceability through ingestion manifests and load timestamps.

## 3. Architecture

CDEBite follows a Medallion Architecture.

| Layer | Purpose | Technology |
|---|---|---|
| Bronze | Source ingestion and raw data preservation | Airbyte, Amazon S3 |
| Silver | Standardisation, cleansing, deduplication and validation | Python, PyArrow, Parquet |
| Gold | Dimensional modelling and analytical marts | Amazon Redshift, dbt |

### Data flow

1. PostgreSQL, Amazon S3 Parquet and Google Drive/Sheets provide the source datasets.
2. Airbyte handles source ingestion and writes raw data to Amazon S3.
3. Google Drive datasets are converted into Parquet format.
4. Bronze validation checks ingestion outputs and manifests.
5. The Silver processing layer standardises schemas, applies data quality rules and generates validated Parquet datasets.
6. Validated Silver datasets are loaded into Amazon Redshift using staging tables and controlled replacement.
7. dbt builds staging, intermediate and analytical models in the warehouse.
8. Apache Airflow orchestrates the end-to-end pipeline.

## 4. Technology Stack

| Category | Technology |
|---|---|
| Programming | Python, SQL |
| Data ingestion | Airbyte |
| Orchestration | Apache Airflow |
| Processing | PyArrow, Pandas |
| Storage | Amazon S3 |
| Data warehouse | Amazon Redshift Serverless |
| Transformation | dbt |
| Infrastructure as Code | Terraform |
| Containerisation | Docker |
| CI / AWS authentication | GitHub Actions, AWS OIDC |
| Testing | pytest, dbt tests |
| Environment and dependency management | uv |

## 5. Repository Structure

```text
CDEBite/
│
├── .github/
│   └── workflows/
│
├── infrastructure/
│   └── terraform/
│       ├── environments/
│       └── modules/
│
├── ingestion/
│   ├── bronze/
│   └── google_drive/
│
├── processing/
│   └── silver/
│
├── orchestration/
│   └── airflow/
│       ├── dags/
│       ├── Dockerfile
│       └── docker-compose.yaml
│
├── transformations/
│   ├── cdebite/
│   │   ├── models/
│   │   │   ├── staging/
│   │   │   ├── intermediate/
│   │   │   └── marts/
│   │   ├── tests/
│   │   └── dbt_project.yml
│   ├── sql/
│   ├── pyproject.toml
│   └── uv.lock
│
├── tests/
│
├── docs/
│
├── README.md
└── pytest.ini
```

## 6. Data Processing and Transformation

### Bronze Layer

The Bronze layer captures source data and preserves the ingested datasets in Amazon S3.

It incorporates:
- PostgreSQL ingestion.
- S3 Parquet ingestion.
- Google Drive/Sheets ingestion.
- Google Drive-to-Parquet conversion.
- Ingestion manifest generation.
- Bronze validation.

### Silver Layer

The Silver layer standardises the ingested data and enforces data contracts.

Processing includes:
- Schema and column-order enforcement.
- Data type standardisation.
- Duplicate detection and deduplication.
- Primary-key validation.
- Timestamp precision enforcement.
- Dataset-level validation.
- Silver manifest generation.

### Gold Layer

The Gold layer is implemented in Amazon Redshift using dbt.

It contains:
- Source staging models.
- Intermediate transformation models.
- Dimensional models.
- Fact tables.
- Analytical marts.
- Generic and singular data tests.

The analytical models support reporting and analysis across orders, payments, restaurants, couriers, marketing, refunds and operational performance.

## 7. Data Warehouse Loading and Traceability

Validated Silver Parquet datasets are loaded into Redshift through a controlled staging process.

The loading implementation:
- Creates run-specific staging tables.
- Loads and validates staged datasets.
- Replaces target data through a controlled transaction.
- Adds a `load_time` timestamp to the raw warehouse tables.
- Cleans up staging tables after successful loading.

The dbt analytical table models also expose `load_time` to support warehouse-level data lineage and traceability.

## 8. Pipeline Orchestration

Apache Airflow orchestrates the end-to-end workflow through the DAG:

`cdebite_bronze_ingestion`

The pipeline includes the following tasks:

1. `sync_postgres`
2. `sync_google_drive`
3. `convert_google_drive_to_parquet`
4. `sync_s3_parquet`
5. `validate_bronze`
6. `process_silver`
7. `load_redshift`
8. `run_dbt_build`

The workflow manages task dependencies and supports controlled task retries.

## 9. Validation and Test Results

### Python tests

The local pytest suite contains six tests covering:

- GPS ping deduplication.
- Support/refund order ID normalisation.
- App event deduplication.
- Duplicate and primary-key validation.
- Silver column-order contracts.
- Arrow timestamp precision.

Latest verified result:

**6 passed, 0 failed.**

Run the tests using:

```bash
uv run pytest -v
```

### dbt validation

The successful end-to-end pipeline run reported:

| Metric | Result |
|---|---:|
| Table models | 19 |
| Views | 22 |
| Data tests | 115 |
| Total successful operations | 156 |
| Warnings | 0 |
| Errors | 0 |

### End-to-end pipeline verification

The successful Airflow run on 27 December 2026 recorded:

- All eight pipeline tasks successful.
- 12 datasets loaded into Redshift.
- 234,961 rows processed by the Redshift loader.
- dbt build completed successfully.
- 156 successful dbt operations.

### Load timestamp verification

The `load_time` column was independently verified in:

| Schema | Tables verified |
|---|---:|
| raw | 12 |
| analytics | 19 |
| **Total** | **31** |

## 10. Infrastructure

AWS infrastructure is managed through Terraform.

The project uses AWS services including:

- Amazon S3 for data lake storage.
- Amazon Redshift Serverless for analytical warehousing.
- AWS IAM for access management.
- Supporting networking and compute infrastructure.

The development Redshift workgroup is:

`cdebite-dev-workgroup`

AWS region:

`eu-west-1`

GitHub Actions has an AWS OIDC authentication workflow for validating identity without storing long-lived AWS access credentials in GitHub workflow configuration.

## 11. Running the Project

### Prerequisites

- Python 3.12 or later.
- uv.
- Docker and Docker Compose.
- AWS CLI configured with appropriate permissions.
- Terraform.
- Access to the configured AWS environment.
- Airbyte configured with the required source connections.

### Run local tests

```bash
uv run pytest -v
```

### Start Airflow

From the project root:

```powershell
docker compose -f orchestration/airflow/docker-compose.yaml up -d --build
```

Airflow is exposed locally on:

`http://localhost:8081`

### Run dbt

From the project root:

```bash
uv run --project transformations --active dbt build --project-dir transformations/cdebite
```

The dbt profile and target credentials must be configured for the selected environment.

### Infrastructure provisioning

Terraform configurations are maintained under:

`infrastructure/terraform/`

Review the environment variables, backend configuration, AWS credentials and Terraform plan before applying infrastructure changes.

## 12. Security and Configuration

Credentials and environment-specific settings should be supplied through environment variables or approved secret-management mechanisms.

Do not commit:
- AWS access keys or secret keys.
- Airflow passwords or secret keys.
- Database credentials.
- `.env` files containing secrets.
- Private certificates or tokens.

Use IAM roles and AWS OIDC where supported.

## 13. Current Project Status

As of 27 December 2026, the core data engineering pipeline has completed a successful end-to-end execution.

Verified components include:
- Multi-source ingestion.
- Bronze validation.
- Silver processing and schema contracts.
- Redshift warehouse loading.
- dbt transformations and data tests.
- Airflow orchestration.
- Load timestamp implementation.
- Local Python test suite.

CI/CD automation beyond AWS OIDC authentication, container registry publication and final submission documentation remain separate deployment and project-completion activities.

## 14. Conclusion

CDEBite demonstrates the implementation of a multi-source data engineering platform using modern cloud data technologies.

The project integrates ingestion, storage, processing, orchestration, warehousing and analytics engineering into a unified workflow, with data quality validation and traceability incorporated across the pipeline.

The completed implementation provides a foundation for reliable analytical processing and business intelligence in the on-demand food delivery domain.