# CDEBite — End-to-End Data Engineering Platform

## 1. Project Overview

CDEBite is an end-to-end data engineering capstone project that implements a unified, multi-source data ingestion and analytics platform for the on-demand food delivery domain.

The platform integrates operational data from PostgreSQL, behavioural and operational Parquet datasets stored in Amazon S3, and business datasets maintained in Google Drive/Sheets. It processes and standardises these sources through a Medallion Architecture before loading them into Amazon Redshift for analytical modelling and reporting.

The solution demonstrates the implementation of a modern data engineering workflow encompassing data ingestion, processing, orchestration, data quality validation, cloud infrastructure provisioning, warehouse modelling, containerisation and CI/CD automation.

## 2. Project Objectives

The primary objectives of CDEBite are to:

- Integrate data from multiple heterogeneous source systems.
- Automate ingestion and processing workflows.
- Implement Bronze, Silver and Gold data layers.
- Apply schema enforcement, deduplication and data quality controls.
- Provision and manage cloud infrastructure using Terraform.
- Orchestrate pipeline execution with Apache Airflow.
- Build dimensional models and analytical marts using dbt.
- Maintain data traceability through ingestion manifests and load timestamps.
- Containerise the pipeline application using Docker.
- Implement automated quality checks and container image publication through GitHub Actions.

## 3. System Architecture

CDEBite follows a Medallion Architecture, separating data ingestion, processing and analytical modelling into three logical layers.

| Layer | Purpose | Technologies |
|---|---|---|
| Bronze | Source ingestion and raw data preservation | Airbyte, Amazon S3 |
| Silver | Standardisation, cleansing, deduplication and validation | Python, Pandas, PyArrow, Parquet |
| Gold | Dimensional modelling and analytical marts | Amazon Redshift, dbt |

### End-to-end data flow

1. PostgreSQL, Amazon S3 Parquet and Google Drive/Sheets provide the source datasets.
2. Airbyte handles configured source ingestion and writes data to Amazon S3 Bronze.
3. Google Drive datasets are converted into Parquet format.
4. Bronze validation checks ingestion outputs and manifests.
5. The Silver processing layer standardises schemas, applies data quality rules and generates validated Parquet datasets.
6. Validated Silver datasets are loaded into Amazon Redshift using staging tables and controlled replacement.
7. dbt builds staging, intermediate and analytical models in the warehouse.
8. Apache Airflow orchestrates the end-to-end pipeline.

Terraform manages AWS infrastructure, while Docker packages the Airflow application and associated pipeline code. GitHub Actions automates code quality checks and the build and publication of container images to Amazon ECR.

See the [System Architecture](docs/architecture.md) document for the detailed architecture and component interactions.

## 4. Technology Stack

| Category | Technology |
|---|---|
| Programming | Python, SQL |
| Data ingestion | Airbyte |
| Orchestration | Apache Airflow |
| Data processing | Pandas, PyArrow |
| Data lake storage | Amazon S3 |
| Data warehouse | Amazon Redshift Serverless |
| Transformation | dbt |
| Infrastructure as Code | Terraform |
| Containerisation | Docker, Docker Compose |
| CI/CD | GitHub Actions |
| Container registry | Amazon ECR |
| AWS authentication for CI/CD | GitHub Actions OIDC |
| Testing | pytest, Ruff, dbt tests |
| Environment and dependency management | uv |

## 5. Repository Structure

The repository is organised into the following principal components:

```text
CDEBite/
│
├── .github/
│   ├── workflows/
│   │   ├── aws-oidc-test.yml
│   │   └── python-tests.yml
│   └── README.md
│
├── docker/
│
├── infrastructure/
│   ├── terraform/
│   │   ├── bootstrap/
│   │   ├── environments/
│   │   │   └── dev/
│   │   └── modules/
│   │       ├── ec2/
│   │       ├── ecr/
│   │       ├── iam/
│   │       ├── networking/
│   │       ├── redshift/
│   │       └── s3/
│   └── README.md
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
│       ├── docker-compose.yaml
│       └── requirements.txt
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
├── docs/
│   ├── architecture.md
│   ├── data-dictionary.md
│   ├── deployment.md
│   └── testing-and-validation.md
│
├── README.md
└── pytest.ini
```

Additional local development directories and generated files, including `.venv`, `.pytest_cache`, `.ruff_cache` and Airflow logs, are excluded from the documented project structure.

## 6. Data Processing and Transformation

### 6.1 Bronze Layer

The Bronze layer captures source data and preserves ingested datasets in Amazon S3.

Its responsibilities include:

- PostgreSQL ingestion.
- S3 Parquet ingestion.
- Google Drive/Sheets ingestion.
- Google Drive-to-Parquet conversion.
- Ingestion manifest generation.
- Bronze validation.

The layer prioritises source preservation and ingestion traceability rather than analytical transformation.

### 6.2 Silver Layer

The Silver layer standardises ingested data and enforces data contracts.

Processing includes:

- Schema and column-order enforcement.
- Data type standardisation.
- Duplicate detection and deduplication.
- Primary-key validation.
- Timestamp precision enforcement.
- Dataset-level validation.
- Silver manifest generation.

### 6.3 Gold Layer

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

The dbt analytical table models also expose `load_time` to support warehouse-level data traceability.

The detailed source inventory, field definitions and analytical mappings are documented in the [Data Dictionary](docs/data-dictionary.md).

## 8. Pipeline Orchestration

Apache Airflow orchestrates the end-to-end workflow through the DAG:

`cdebite_bronze_ingestion`

The pipeline consists of eight tasks:

1. `sync_postgres`
2. `sync_google_drive`
3. `convert_google_drive_to_parquet`
4. `sync_s3_parquet`
5. `validate_bronze`
6. `process_silver`
7. `load_redshift`
8. `run_dbt_build`

The workflow manages task dependencies and supports controlled task retries.

## 9. Infrastructure and CI/CD

### Infrastructure Management

AWS infrastructure is managed through Terraform, with separate bootstrap and development environment configurations.

The project includes configuration for:

- Amazon S3 data lake storage.
- Terraform remote state storage.
- Amazon Redshift Serverless.
- AWS IAM roles and permissions.
- Networking and security groups.
- Amazon ECR container registry.
- Supporting CloudWatch resources.

Terraform remote state is stored in Amazon S3, with state locking enabled through the S3 backend lockfile mechanism.

### Containerisation

Docker packages the Airflow application and its associated ingestion, processing and transformation code into a deployable container image.

Docker Compose is used to run the local Airflow development environment.

### Continuous Integration and Image Publication

GitHub Actions automates the code quality and container publication workflow.

The implemented workflow includes:

- Dependency installation using uv.
- Ruff linting.
- pytest execution.
- AWS authentication using OpenID Connect (OIDC).
- Docker image build and publication to Amazon ECR.
- Commit-based image tagging.

The published image is stored in the project ECR repository:

`cdebite-airflow`

Image publication is implemented; automated deployment of the published image to a running production environment is not claimed.

## 10. Validation and Test Results

CDEBite incorporates validation across the ingestion, processing and warehouse transformation stages.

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

### Code quality

Ruff linting is included in the GitHub Actions quality workflow.

### dbt validation

The successful end-to-end pipeline run reported:

| Metric | Result |
|---|---:|
| Table models | 19 |
| Views | 22 |
| Data tests | 115 |
| Successful operations | 156 |
| Warnings | 0 |
| Errors | 0 |
| Skipped operations | 0 |

### End-to-end pipeline verification

The successful Airflow run recorded:

- All eight pipeline tasks successful.
- 12 datasets loaded into Redshift.
- 234,961 rows processed by the Redshift loader.
- dbt build completed successfully.
- 156 successful dbt operations.

### Load timestamp verification

The `load_time` column was independently verified in:

| Schema | Tables verified |
|---|---:|
| `raw` | 12 |
| `analytics` | 19 |
| **Total** | **31** |

Additional testing methodology and execution evidence are available in the [Testing and Validation Report](docs/testing-and-validation.md).

## 11. Running the Project

### Prerequisites

- Python 3.12 or later.
- uv.
- Docker Desktop and Docker Compose.
- AWS CLI configured with appropriate permissions.
- Terraform.
- Git.
- Access to the configured AWS environment.
- Airbyte configured with the required source connections.

### Repository setup

Clone the repository:

```powershell
git clone https://github.com/Yetpet/CDEBite.git
cd CDEBite
```

Install project dependencies:

```powershell
uv sync --project transformations
```

### Run local tests

```powershell
uv run pytest -v
```

### Start Airflow

From the project root:

```powershell
docker compose -f orchestration/airflow/docker-compose.yaml up -d --build
```

The local Airflow interface is exposed at:

`http://localhost:8081`

### Run dbt

From the project root:

```powershell
uv run --project transformations --active dbt build --project-dir transformations/cdebite --target dev
```

The dbt profile and target credentials must be configured for the selected environment.

### Infrastructure provisioning

Terraform configurations are maintained under:

`infrastructure/terraform/`

Review the backend configuration, AWS credentials, environment variables and Terraform execution plan before applying infrastructure changes.

Detailed setup and deployment instructions are provided in the [Deployment and Setup Guide](docs/deployment.md).

## 12. Security and Configuration

Credentials and environment-specific settings should be supplied through environment variables, AWS IAM roles or approved secret-management mechanisms.

Do not commit:

- AWS access keys or secret keys.
- Airflow passwords or secret keys.
- Database credentials.
- `.env` files containing secrets.
- Private certificates or tokens.

Use IAM roles and AWS OIDC where supported.

## 13. Project Status

The CDEBite development environment has successfully completed an end-to-end pipeline execution.

The following components have been implemented and verified:

- Multi-source ingestion from PostgreSQL, Amazon S3 and Google Drive/Sheets.
- Bronze ingestion validation and manifest generation.
- Silver processing, standardisation and schema contracts.
- Redshift warehouse loading and staging-table cleanup.
- dbt transformations, analytical models and data tests.
- Airflow orchestration across all eight pipeline tasks.
- Warehouse load timestamp implementation.
- Local Python test suite and Ruff linting.
- Docker container build and Airflow DAG import verification.
- GitHub Actions quality checks.
- AWS OIDC authentication for GitHub Actions.
- Container image publication to Amazon ECR.
- Terraform-managed development infrastructure and remote state.

The successful development pipeline run processed 12 datasets and loaded 234,961 rows into Redshift. The dbt build completed with 156 successful operations and no warnings or errors.

The project has therefore demonstrated the core ingestion-to-analytics workflow and its supporting infrastructure and automation.

Production deployment, automated deployment to a running environment, and further operational hardening remain outside the verified implementation described here.

## 14. Supporting Documentation

The following documents provide further technical details:

| Document | Description |
|---|---|
| [System Architecture](docs/architecture.md) | Architecture overview, components and data flows |
| [Data Dictionary](docs/data-dictionary.md) | Source dataset inventory, field definitions and relationships |
| [Deployment and Setup Guide](docs/deployment.md) | Environment setup, AWS configuration and execution procedures |
| [Testing and Validation Report](docs/testing-and-validation.md) | Testing strategy, validation controls and execution evidence |

## 15. Conclusion

CDEBite demonstrates the implementation of a multi-source data engineering platform using modern cloud data technologies.

By integrating ingestion, storage, processing, orchestration, warehousing, analytics engineering, infrastructure as code and CI/CD automation, the project provides a unified workflow for transforming operational data into structured analytical outputs.

The implementation demonstrates practical application of data engineering principles, cloud infrastructure management, data quality controls and analytical modelling within the on-demand food delivery domain.
