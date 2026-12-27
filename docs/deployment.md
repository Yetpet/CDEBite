# CDEBite — Deployment and Setup Guide

## 1. Overview

This document describes the development environment, infrastructure configuration and deployment procedures for the CDEBite data engineering platform.

The project uses Terraform for AWS infrastructure management, Docker Compose for local Airflow services, Airbyte for ingestion, and dbt for warehouse transformations.

## 2. Prerequisites

Install and configure the following:

| Component | Purpose |
|---|---|
| Python 3.12+ | Data processing and testing |
| uv | Python dependency and environment management |
| Docker Desktop | Container runtime |
| Docker Compose | Airflow service orchestration |
| AWS CLI | AWS resource access |
| Terraform | Infrastructure provisioning |
| Git | Source control |
| Airbyte | Source ingestion |
| dbt-redshift | Warehouse transformation |

Confirm the installations:

```powershell
python --version
uv --version
docker --version
docker compose version
aws --version
terraform version
git --version
```

## 3. Repository Setup

Clone the project repository:

```powershell
git clone <repository-url>
cd CDEBite
```

Install project dependencies:

```powershell
uv sync --project transformations
```

Run the local test suite:

```powershell
uv run pytest -v
```

The repository-level `pytest.ini` configures Python import discovery and test collection.

## 4. AWS Configuration

Configure AWS CLI using an authorised development profile:

```powershell
aws configure --profile default
```

Confirm AWS identity:

```powershell
aws sts get-caller-identity --profile default
```

The project uses the AWS region:

`eu-west-1`

AWS access must have the permissions required for the configured S3, Redshift, IAM and infrastructure resources.

Do not commit access keys or secret credentials to Git.

## 5. Infrastructure Provisioning

Terraform configuration is maintained in:

`infrastructure/terraform/`

The project uses environment-specific Terraform configuration and reusable infrastructure modules.

Before provisioning:

```powershell
terraform -chdir=infrastructure/terraform/environments/dev init
terraform -chdir=infrastructure/terraform/environments/dev validate
terraform -chdir=infrastructure/terraform/environments/dev plan
```

Review the execution plan carefully before applying:

```powershell
terraform -chdir=infrastructure/terraform/environments/dev apply
```

Infrastructure changes should be made through Terraform rather than manual resource modifications wherever possible.

## 6. Airbyte Configuration

Airbyte is used to synchronise the configured data sources.

The development environment includes connections for:

- PostgreSQL to Amazon S3 Bronze.
- Existing Amazon S3 Parquet datasets.
- Google Drive/Sheets to Amazon S3 Bronze.

Google Drive spreadsheet data is converted into Parquet before downstream Silver processing.

The configured source connections, destinations, streams and synchronization settings must be available before executing the Airflow ingestion workflow.

## 7. Airflow Deployment

Airflow is deployed locally using Docker Compose.

The configuration is maintained in:

`orchestration/airflow/docker-compose.yaml`

### Environment configuration

Provide the required environment variables through the configured local environment file.

These include:

- Airflow database password.
- Airflow administrator credentials.
- Airflow API and JWT secrets.
- Fernet encryption key.
- AWS credentials and region.

Do not commit the environment file.

### Build and start services

From the project root:

```powershell
docker compose -f orchestration/airflow/docker-compose.yaml up -d --build
```

Check service status:

```powershell
docker compose -f orchestration/airflow/docker-compose.yaml ps
```

Access the Airflow interface:

`http://localhost:8081`

### Inspect DAGs

```powershell
docker compose -f orchestration/airflow/docker-compose.yaml exec airflow-scheduler airflow dags list
```

Inspect task definitions:

```powershell
docker compose -f orchestration/airflow/docker-compose.yaml exec airflow-scheduler airflow tasks list cdebite_bronze_ingestion
```

## 8. Pipeline Execution

The end-to-end pipeline is orchestrated through:

`cdebite_bronze_ingestion`

The DAG coordinates:

1. PostgreSQL synchronization.
2. Google Drive synchronization.
3. Google Drive Parquet conversion.
4. S3 Parquet synchronization.
5. Bronze validation.
6. Silver processing.
7. Redshift warehouse loading.
8. dbt build.

Pipeline execution and task status can be monitored through the Airflow UI.

## 9. Silver Processing

Silver processing code is maintained in:

`processing/silver/silver.py`

The process consumes validated Bronze datasets, applies standardisation and quality checks, and writes the resulting Parquet datasets to the Silver storage location.

Silver manifests record processing metadata and output dataset information.

## 10. Redshift Warehouse

The project uses Amazon Redshift Serverless.

Development workgroup:

`cdebite-dev-workgroup`

Database:

`dev`

AWS region:

`eu-west-1`

The warehouse contains:

- `raw` — loaded Silver datasets.
- `raw_stage` — temporary run-specific staging tables.
- `analytics` — dbt-managed analytical models.

The Redshift Data API can be used for SQL execution and warehouse inspection.

## 11. dbt Deployment and Execution

The dbt project is located at:

`transformations/cdebite/`

The project uses the Redshift adapter.

Run parsing:

```powershell
uv run --project transformations --active dbt parse --project-dir transformations/cdebite
```

Run transformations and tests:

```powershell
uv run --project transformations --active dbt build --project-dir transformations/cdebite --target dev
```

A valid dbt profile and the necessary Redshift connectivity are required.

## 12. Testing

Run local Python tests:

```powershell
uv run pytest -v
```

Run dbt transformations and tests:

```powershell
uv run --project transformations --active dbt build --project-dir transformations/cdebite --target dev
```

Inspect Airflow task status through the Airflow UI or CLI.

## 13. Shutdown

Stop Airflow services:

```powershell
docker compose -f orchestration/airflow/docker-compose.yaml down
```

To preserve the Airflow metadata database, do not add the `-v` option.

## 14. Deployment Considerations

The documented environment is the development deployment.

Production deployment would require additional controls, including:

- Dedicated production credentials and IAM roles.
- Managed secrets.
- Environment-specific Terraform state.
- Automated CI/CD testing and deployment.
- Container registry publication.
- Monitoring and alerting.
- Backup and recovery procedures.
- Formal release and rollback controls.

These should be implemented and verified before describing the platform as production-deployed.