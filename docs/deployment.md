

# CDEBite — Deployment and Setup Guide

## 1. Overview

This document describes the development environment, infrastructure configuration, local deployment procedures and CI/CD process for the CDEBite data engineering platform.

The project uses:

- Terraform for AWS infrastructure management.
- Docker Compose for local Airflow services.
- Airbyte for source ingestion.
- Apache Airflow for workflow orchestration.
- Python and PyArrow for Silver processing.
- Amazon Redshift Serverless for analytical warehousing.
- dbt for warehouse transformations.
- GitHub Actions for automated quality checks and container image publication.
- Amazon ECR for container image storage.

The current implementation supports local development and AWS-hosted data infrastructure. Automated deployment to a continuously running production Airflow environment has not yet been implemented.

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
git clone https://github.com/Yetpet/CDEBite.git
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

The project uses the root Python virtual environment. Avoid creating a separate virtual environment inside `transformations`.

## 4. AWS Configuration

The project uses AWS region:

`eu-west-1`

Two AWS CLI profiles have distinct purposes:

- `default` — used for general AWS CLI access and local application operations where configured.
- `terraform` — used by the Terraform S3 backend.

Configure the required profiles using authorised AWS credentials:

```powershell
aws configure --profile default
```

```powershell
aws configure --profile terraform
```

Verify the identities:

```powershell
aws sts get-caller-identity --profile default
```

```powershell
aws sts get-caller-identity --profile terraform
```

Terraform's backend configuration specifies the `terraform` profile, while local AWS operations may use the `default` profile.

AWS access must have the permissions required for the configured S3, Redshift, IAM, ECR and infrastructure resources.

Do not commit access keys or secret credentials to Git. GitHub Actions uses AWS OpenID Connect (OIDC) for workflow authentication rather than storing long-lived AWS credentials.

## 5. Infrastructure Provisioning

Terraform configuration is maintained in:

`infrastructure/terraform/`

The project separates infrastructure management into:

| Configuration | Responsibility |
|---|---|
| `bootstrap/` | Terraform state infrastructure |
| `environments/dev/` | CDEBite development infrastructure |
| `modules/` | Reusable AWS infrastructure components |

### 5.1 Terraform remote state

Terraform state is stored in the S3 bucket:

`cdebite-tfstate-6163`

The configurations use separate state keys:

| Configuration | Remote state key |
|---|---|
| Bootstrap | `bootstrap/terraform.tfstate` |
| Development | `dev/terraform.tfstate` |

The backend uses encryption and S3 state locking through `use_lockfile`.

The state bucket must exist before Terraform can initialise either remote backend. The bootstrap configuration manages this infrastructure, but its initial backend also depends on the existing state bucket.

### 5.2 Initialise and validate development infrastructure

From the project root:

```powershell
terraform -chdir=infrastructure/terraform/environments/dev init
```

Validate the configuration:

```powershell
terraform -chdir=infrastructure/terraform/environments/dev validate
```

Review the infrastructure plan:

```powershell
terraform -chdir=infrastructure/terraform/environments/dev plan
```

Review the execution plan carefully before applying changes:

```powershell
terraform -chdir=infrastructure/terraform/environments/dev apply
```

Infrastructure changes should be made through Terraform rather than manual resource modifications wherever possible.

The bootstrap configuration can be inspected independently:

```powershell
terraform -chdir=infrastructure/terraform/bootstrap plan
```

Do not destroy the bootstrap state infrastructure while the development Terraform configuration still depends on it.

## 6. Airbyte Configuration

Airbyte is used to synchronise the configured data sources.

The development environment includes connections for:

- PostgreSQL to Amazon S3 Bronze.
- Existing Amazon S3 Parquet datasets.
- Google Drive/Sheets to Amazon S3 Bronze.

Google Drive spreadsheet data is converted into Parquet before downstream Silver processing.

The configured source connections, destinations, streams and synchronization settings must be available before executing the Airflow ingestion workflow.

Airbyte connection configuration is maintained separately from the Terraform infrastructure configuration.

## 7. Airflow Deployment

Airflow is deployed locally using Docker Compose.

The configuration is maintained in:

`orchestration/airflow/docker-compose.yaml`

### 7.1 Environment configuration

Provide the required environment variables through the configured local environment file:

`orchestration/airflow/.env`

These include:

- Airflow database password.
- Airflow administrator credentials.
- Airflow API and JWT secrets.
- Fernet encryption key.
- AWS credentials and region.
- Other environment-specific configuration required by the services.

Do not commit the environment file or share its secret values.

### 7.2 Build and start services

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

### 7.3 Inspect DAGs

List available DAGs:

```powershell
docker compose -f orchestration/airflow/docker-compose.yaml exec airflow-scheduler airflow dags list
```

Inspect task definitions:

```powershell
docker compose -f orchestration/airflow/docker-compose.yaml exec airflow-scheduler airflow tasks list cdebite_bronze_ingestion
```

Airflow DAG code is maintained in:

`orchestration/airflow/dags/`

The Docker image packages the ingestion, processing, transformation and DAG code required by the application.

## 8. Pipeline Execution

The end-to-end pipeline is orchestrated through:

`cdebite_bronze_ingestion`

The DAG coordinates eight tasks:

1. `sync_postgres` — PostgreSQL synchronization.
2. `sync_google_drive` — Google Drive synchronization.
3. `convert_google_drive_to_parquet` — Google Drive Parquet conversion.
4. `sync_s3_parquet` — S3 Parquet synchronization.
5. `validate_bronze` — Bronze validation.
6. `process_silver` — Silver processing.
7. `load_redshift` — Redshift warehouse loading.
8. `run_dbt_build` — dbt transformation and testing.

Pipeline execution and task status can be monitored through the Airflow UI or CLI.

## 9. Silver Processing

Silver processing code is maintained in:

`processing/silver/`

The process consumes validated Bronze datasets, applies standardisation and quality checks, and writes the resulting Parquet datasets to the Silver storage location.

Silver processing includes schema enforcement, data type standardisation, deduplication and validation.

Silver manifests record processing metadata and output dataset information.

## 10. Redshift Warehouse

The project uses Amazon Redshift Serverless.

| Configuration | Value |
|---|---|
| Workgroup | `cdebite-dev-workgroup` |
| Database | `dev` |
| AWS region | `eu-west-1` |

The warehouse contains:

- `raw` — loaded Silver datasets.
- `raw_stage` — schema used for temporary run-specific loading tables.
- `analytics` — dbt-managed analytical models.

Staging tables are removed after successful warehouse loading.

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

## 12. Testing and CI/CD

### 12.1 Local testing

Run Python tests:

```powershell
uv run pytest -v
```

Run Ruff lint checks:

```powershell
uv run --project transformations --active ruff check .
```

Run dbt transformations and tests:

```powershell
uv run --project transformations --active dbt build --project-dir transformations/cdebite --target dev
```

Inspect Airflow task status through the Airflow UI or CLI.

### 12.2 GitHub Actions

The project uses GitHub Actions workflows under:

`.github/workflows/`

The `python-tests.yml` workflow performs automated quality checks and container image publication.

The quality stage:

1. Checks out the repository.
2. Sets up Python and uv.
3. Installs locked project dependencies.
4. Runs Ruff lint checks.
5. Runs the Python test suite.

On pushes to the main branch, the publication stage:

1. Authenticates to AWS through GitHub OIDC.
2. Logs into Amazon ECR.
3. Builds the Airflow Docker image.
4. Publishes the image to the configured ECR repository.

### 12.3 Amazon ECR

The container image is published to:

`488880585840.dkr.ecr.eu-west-1.amazonaws.com/cdebite-airflow`

Images are tagged using the corresponding Git commit SHA, allowing published versions to be identified and traced to repository changes.

The ECR repository uses immutable image tags and image scanning on push.

Image publication is implemented and verified. Automated deployment of the published image to a continuously running production Airflow environment is not currently implemented.

## 13. Shutdown

Stop Airflow services:

```powershell
docker compose -f orchestration/airflow/docker-compose.yaml down
```

To preserve the Airflow metadata database, do not add the `-v` option.

## 14. Deployment Considerations

The documented environment represents the development deployment and the implemented CI/CD image publication process.

The project has successfully demonstrated:

- Local Airflow orchestration.
- AWS-hosted S3 and Redshift infrastructure.
- Terraform-managed infrastructure with remote state.
- Docker image construction.
- GitHub Actions quality checks.
- AWS OIDC authentication.
- Amazon ECR image publication.

Further work required before describing the platform as production-deployed includes:

- A continuously running production Airflow environment.
- Automated deployment of published container images.
- Dedicated production credentials and IAM roles.
- Managed secrets.
- Environment-specific deployment configuration.
- Monitoring and alerting.
- Backup and recovery procedures.
- Formal release and rollback controls.

These activities should be implemented and verified before claiming production deployment.

