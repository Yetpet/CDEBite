# CDEBite — Testing and Data Validation Report

## 1. Purpose

This document describes the testing and validation approach implemented in the CDEBite data engineering platform.

The objective is to demonstrate data correctness, schema consistency, transformation reliability and successful execution across the Bronze, Silver and Gold layers.

Testing is performed at multiple levels:

- Python unit and contract tests.
- Bronze ingestion validation.
- Silver data quality validation.
- Redshift loading validation.
- dbt model and data tests.
- End-to-end Airflow pipeline execution.

## 2. Testing Strategy

| Testing layer | Validation focus | Technology |
|---|---|---|
| Python unit tests | Processing logic and data handling | pytest |
| Silver contract tests | Column ordering and timestamp precision | pytest, PyArrow |
| Bronze validation | Ingestion outputs and manifest integrity | Python |
| Redshift loading | Dataset loading and row-count validation | Redshift Data API |
| dbt tests | Analytical model and data integrity | dbt |
| End-to-end testing | Pipeline task execution and dependencies | Apache Airflow |

## 3. Python Unit and Contract Tests

The local test suite is maintained under:

`tests/`

The suite currently contains six tests.

### 3.1 Silver transformation tests

| Test | Purpose |
|---|---|
| `test_gps_deduplication_keeps_earliest_received_record` | Confirms GPS deduplication retains the earliest received record |
| `test_support_refund_order_id_is_normalized` | Validates support/refund order identifier normalisation |
| `test_app_event_deduplication_keeps_latest_ingested_record` | Confirms application event deduplication retains the latest ingested record |
| `test_duplicate_and_primary_key_checks_report_failures` | Confirms duplicate and primary-key validation identifies failures |

### 3.2 Silver contract tests

| Test | Purpose |
|---|---|
| `test_all_silver_contract_orders_are_exact` | Validates exact expected column ordering |
| `test_arrow_timestamp_contract_is_microseconds` | Validates timestamp precision using microseconds |

### 3.3 Execution

Run the tests from the repository root:

```powershell
uv run pytest -v
```

Latest verified result:

```text
6 passed in 1.59s
```

All six tests passed.

## 4. Bronze Validation

The Bronze validation process checks the ingestion outputs stored in Amazon S3.

Its responsibilities include:

- Inspecting the ingestion manifest.
- Identifying expected source datasets.
- Checking the latest successful ingestion outputs.
- Validating dataset availability.
- Checking the expected file formats and ingestion metadata.

The validation stage runs after source synchronization and before Silver processing.

## 5. Silver Data Quality Validation

The Silver layer applies standardisation and data quality controls to the ingested datasets.

### Controls implemented

- Schema validation.
- Exact column-order enforcement.
- Data type consistency.
- Primary-key validation.
- Duplicate detection.
- Dataset-specific deduplication.
- Timestamp precision validation.
- Parquet output validation.

The processing layer generates a Silver manifest to record information about the resulting datasets and processing run.

## 6. Redshift Loading Validation

The warehouse loader uses a staging-based loading approach.

The loading process:

1. Creates run-specific staging tables.
2. Copies Silver Parquet datasets into staging.
3. Validates staged row counts.
4. Replaces the corresponding raw warehouse datasets through a controlled transaction.
5. Adds a consistent `load_time` timestamp to the raw tables.
6. Cleans up staging tables after successful loading.

This approach separates data preparation from target replacement and helps prevent partially completed dataset loads.



## 7. dbt Testing

dbt provides warehouse transformation validation.

The project contains:

- Staging models.
- Intermediate models.
- Dimensional models.
- Analytical marts.
- Model-level tests.
- Singular SQL data tests.

The latest successful development dbt build reported:

| Metric | Result |
|---|---:|
| Table models | 19 |
| Views | 22 |
| Data tests | 115 |
| PASS | 156 |
| WARN | 0 |
| ERROR | 0 |
| SKIP | 0 |

Execution completed successfully.

The dbt build and its tests are executed and verified through the Airflow development pipeline. GitHub Actions currently focuses on Python quality checks and automated container image publication. Separate dbt execution within GitHub Actions is not part of the current CI design.

## 8. End-to-End Integration Testing

The Airflow DAG `cdebite_bronze_ingestion` coordinates the complete data pipeline.

The successful run on 27 December 2026 used:

`manual__2026-12-27T10:38:19.541493+00:00`

### Task execution results

| Task | Result |
|---|---|
| `sync_postgres` | SUCCESS |
| `sync_google_drive` | SUCCESS |
| `convert_google_drive_to_parquet` | SUCCESS |
| `sync_s3_parquet` | SUCCESS |
| `validate_bronze` | SUCCESS |
| `process_silver` | SUCCESS |
| `load_redshift` | SUCCESS |
| `run_dbt_build` | SUCCESS |

All eight tasks completed successfully.

### Warehouse loading results

| Metric | Result |
|---|---:|
| Datasets loaded | 12 |
| Rows loaded | 234,961 |
| Silver run | `silver_20261227T110615952238Z` |

### dbt execution

The dbt build completed successfully after a Redshift connectivity issue was resolved by updating the development security-group ingress configuration.

The successful retry completed all 156 reported dbt operations without warnings or errors.

## 9. Load Timestamp Validation

The `load_time` implementation was independently checked against Redshift metadata.

The column was verified in:

| Schema | Tables | Verified |
|---|---:|---|
| `raw` | 12 | Yes |
| `analytics` | 19 | Yes |
| **Total** | **31** | **Yes** |

The raw loading process assigns a common load timestamp to the datasets in a successful load operation. The dbt table models also expose `load_time`.

## 10. Staging Cleanup Validation

The Redshift loader creates run-specific tables in `raw_stage`.

An inspection identified 12 abandoned staging tables from an earlier run. These were removed after confirming they were not part of the latest successful run.

The cleanup was independently verified:

```sql
SELECT COUNT(*) AS remaining_staging_tables
FROM information_schema.tables
WHERE table_schema = 'raw_stage';
```

Result:

```text
remaining_staging_tables = 0
```

The `raw_stage` schema was preserved.



## 11. Test Evidence Summary

| Area | Evidence | Status |
|---|---|---|
| Python tests | 6 passed | Verified |
| Python linting | Ruff checks passed | Verified |
| Bronze validation | Airflow task success | Verified |
| Silver processing | Airflow task success | Verified |
| Redshift loading | 12 datasets, 234,961 rows | Verified |
| dbt build | 156 successful operations | Verified |
| Airflow integration | 8 tasks successful | Verified |
| `load_time` coverage | 31 tables | Verified |
| Staging cleanup | 0 remaining tables | Verified |
| GitHub Actions CI | Automated Ruff and pytest execution | Verified |
| Docker image build | Successful CI image build | Verified |
| AWS OIDC authentication | Successful workflow authentication | Verified |
| ECR publication | Commit-SHA-tagged image published | Verified |





## 12. Known Limitations and Further Improvements

The current validation results demonstrate successful execution in the development environment, alongside implemented CI/CD quality checks and container image publication.

The following areas remain candidates for further hardening:

- Automated dbt build and data-test execution within GitHub Actions.
- Formal failure-injection and recovery testing.
- Automated monitoring and alerting.
- Long-term retention policies for staging and processing artefacts.
- Automated deployment of published container images to a continuously running production Airflow environment.
- Production release, rollback and recovery procedures.

These improvements should be distinguished from functionality already implemented and verified.


## 13. Conclusion

CDEBite incorporates validation throughout the data engineering lifecycle.

The combination of Python tests, ingestion validation, Silver data contracts, Redshift staging validation, dbt tests and Airflow orchestration provides multiple levels of quality control.

The successful end-to-end execution on 27 December 2026 demonstrates that the development pipeline can ingest, process, load and transform its datasets through the complete workflow.