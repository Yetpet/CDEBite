# CDEBite

## Project Overview

CDEBite is a data engineering capstone project focused on building a unified, multi-source data ingestion and dimensional analytics platform for the on-demand food delivery domain.

The project integrates data from PostgreSQL, Amazon S3 Parquet files, and Google Sheets into a central analytics warehouse.

## Architecture

The proposed architecture follows a medallion-style approach:

- **Bronze:** Raw source data stored in Amazon S3.
- **Silver:** Cleaned, standardised and validated data.
- **Gold:** Dimensional models and analytics marts in Amazon Redshift.

## Technology Stack

- Python and SQL
- Amazon S3
- Amazon Redshift Serverless
- Apache Airflow
- Airbyte
- dbt
- Docker
- Terraform
- GitHub Actions

## Project Status

Currently in Phase 3: AWS Infrastructure and Provisioning.

## Repository Structure

- `infrastructure/terraform/` - AWS infrastructure as code.
- `ingestion/` - Data ingestion pipelines.
- `transformations/` - Data transformation and modelling.
- `orchestration/` - Workflow orchestration.
- `docker/` - Container configurations.
- `docs/` - Project documentation.
