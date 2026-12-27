"""
CDEBite Bronze validation.

Validates:
- PostgreSQL Bronze keys against the live PostgreSQL source.
- Google Drive converted Parquet datasets for presence, readability and schema.
- The latest usable Airbyte S3 generation for each partitioned dataset.
- Bronze inventory and a per-run JSON manifest.

Airflow connection required:
    cdebite_postgres_source

The validator deliberately does not hardcode source row counts, run timestamps,
S3 generation IDs, or a fixed number of partition days.
"""

import json
import logging
import os
import re
from datetime import UTC, datetime
from io import BytesIO

import boto3
import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq
from airflow.exceptions import AirflowException
from botocore.exceptions import BotoCoreError

logger = logging.getLogger(__name__)

S3_BUCKET = os.getenv("CDEBITE_S3_BUCKET", "cdebite-data-6163")
BRONZE_PREFIX = "bronze/"
POSTGRES_CONN_ID = "cdebite_postgres_source"
POSTGRES_SCHEMA = "cde_capstone_project"

# Table names and primary keys are source-contract configuration, not row counts.
POSTGRES_TABLES = {
    "users": "user_id",
    "restaurants": "restaurant_id",
    "couriers": "courier_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
}

# Dataset names and columns are retained as data contracts.
GOOGLE_DRIVE_DATASETS = {
    "courier_shifts_incentives": {
        "shift_id", "courier_id", "city", "vehicle_type",
        "shift_start_ts", "shift_end_ts", "base_hourly_rate",
        "peak_bonus_per_order",
    },
    "marketing_campaigns_promos": {
        "campaign_promo_id", "campaign_name", "promo_code",
        "discount_type", "discount_value", "min_order_subtotal",
        "start_date", "end_date", "target_city",
    },
    "restuarant_commission_contracts": {
        "contract_id", "restaurant_id", "restaurant_name",
        "commission_pct", "onboarding_fee", "effective_from",
        "effective_to",
    },
    "support_refunds_disputes": {
        "ticket_id", "order_id", "reason", "refund_amount",
        "status", "created_at",
    },
}

S3_DATASETS = {
    "app_events": {
        "event_id", "session_id", "user_id", "order_id",
        "restaurant_id", "event_name", "event_timestamp",
        "ingested_at", "promo_code", "device_platform",
        "app_version", "city", "event_properties",
    },
    "driver_gps_pings": {
        "ping_id", "courier_id", "order_id", "ping_timestamp",
        "received_at", "latitude", "longitude", "speed_kmh",
        "heading_deg", "accuracy_m", "courier_status",
        "battery_pct",
    },
}

PARTITION_PATTERN = re.compile(
    r"(?:^|/)cdebite/(?P<dataset>[^/]+)/"
    r"year=(?P<year>\d{4})/month=(?P<month>\d{2})/"
    r"day=(?P<day>\d{2})/.+\.parquet$"
)


def list_s3_objects(s3, prefix):
    paginator = s3.get_paginator("list_objects_v2")
    objects = []
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=prefix):
        objects.extend(page.get("Contents", []))
    return objects


def read_parquet_object(s3, key):
    response = s3.get_object(Bucket=S3_BUCKET, Key=key)
    table = pq.read_table(BytesIO(response["Body"].read()))
    return {
        "rows": table.num_rows,
        "columns": table.column_names,
        "table": table,
    }


def add_check(checks, name, status, details):
    checks.append({
        "name": name,
        "status": status,
        "details": details,
    })


def normalize_key(value):
    return str(value) if value is not None else None


def get_source_postgres_keys():
    """Read live source primary keys through the Airflow connection."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    connection = hook.get_conn()
    source_keys = {}

    try:
        with connection.cursor() as cursor:
            for table_name, primary_key in POSTGRES_TABLES.items():
                query = (
                    f'SELECT "{primary_key}" '
                    f'FROM "{POSTGRES_SCHEMA}"."{table_name}"'
                )
                cursor.execute(query)
                source_keys[table_name] = {
                    normalize_key(row[0])
                    for row in cursor.fetchall()
                    if row[0] is not None
                }
    finally:
        connection.close()

    return source_keys


def validate_postgres(s3, objects, checks):
    results = {}

    try:
        source_keys_by_table = get_source_postgres_keys()
        add_check(
            checks,
            "postgres_source_connection",
            "PASSED",
            f"Connected to PostgreSQL using Airflow connection "
            f"'{POSTGRES_CONN_ID}'.",
        )
    except (AirflowException, psycopg2.Error, OSError, ValueError) as exc:
        add_check(
            checks,
            "postgres_source_connection",
            "FAILED",
            f"Unable to query the live PostgreSQL source: {exc}",
        )
        return results

    for table_name, primary_key in POSTGRES_TABLES.items():
        prefix = (
            f"{BRONZE_PREFIX}postgres/{POSTGRES_SCHEMA}/{table_name}/"
        )
        matching = [
            obj for obj in objects
            if obj["Key"].startswith(prefix)
            and obj["Key"].endswith(".parquet")
        ]

        if not matching:
            add_check(
                checks,
                f"postgres_{table_name}_present",
                "FAILED",
                f"No Parquet objects found under {prefix}",
            )
            continue

        physical_rows = 0
        bronze_keys = set()
        schemas = []
        unreadable = []
        missing_key_column = []

        for obj in matching:
            try:
                metadata = read_parquet_object(s3, obj["Key"])
                table = metadata["table"]
                physical_rows += metadata["rows"]
                schemas.append(tuple(metadata["columns"]))

                if primary_key not in metadata["columns"]:
                    missing_key_column.append(obj["Key"])
                    continue

                key_index = metadata["columns"].index(primary_key)
                bronze_keys.update(
                    normalize_key(value)
                    for value in table.column(key_index).to_pylist()
                    if value is not None
                )
            except (BotoCoreError, pa.ArrowException, OSError, ValueError) as exc:
                unreadable.append({
                    "key": obj["Key"],
                    "error": str(exc),
                })

        source_keys = source_keys_by_table[table_name]
        missing_in_bronze = sorted(source_keys - bronze_keys)
        not_in_source = sorted(bronze_keys - source_keys)
        schema_consistent = bool(schemas) and len(set(schemas)) == 1

        results[table_name] = {
            "object_count": len(matching),
            "physical_row_count": physical_rows,
            "bronze_distinct_primary_keys": len(bronze_keys),
            "live_source_distinct_primary_keys": len(source_keys),
            "missing_source_keys_in_bronze_count": len(missing_in_bronze),
            "bronze_keys_not_in_source_count": len(not_in_source),
            "schema_consistent": schema_consistent,
            "unreadable_objects": unreadable,
            "objects_missing_primary_key": missing_key_column,
        }

        add_check(
            checks,
            f"postgres_{table_name}_readable",
            "FAILED" if unreadable else "PASSED",
            unreadable if unreadable else
            f"All {len(matching)} Parquet object(s) are readable.",
        )
        add_check(
            checks,
            f"postgres_{table_name}_primary_key",
            "FAILED" if missing_key_column else "PASSED",
            {
                "primary_key": primary_key,
                "objects_missing_key_column": missing_key_column,
            },
        )
        add_check(
            checks,
            f"postgres_{table_name}_schema",
            "FAILED" if not schema_consistent else "PASSED",
            "Parquet schemas are consistent across the table's objects."
            if schema_consistent
            else "No readable schema was found or schemas differ.",
        )

        reconciliation_ok = (
            not unreadable
            and not missing_key_column
            and not missing_in_bronze
            and not not_in_source
        )
        add_check(
            checks,
            f"postgres_{table_name}_source_reconciliation",
            "PASSED" if reconciliation_ok else "FAILED",
            {
                "source_unique_keys": len(source_keys),
                "bronze_unique_keys": len(bronze_keys),
                "missing_in_bronze_count": len(missing_in_bronze),
                "not_in_current_source_count": len(not_in_source),
                "note": (
                    "Reconciliation compares distinct primary keys, not "
                    "physical Bronze rows. Repeated keys across append-mode "
                    "files are therefore reported through physical row counts "
                    "without being mistaken for missing source records."
                ),
            },
        )

    return results


def validate_google_drive(s3, checks):
    results = {}

    for dataset, expected_columns in GOOGLE_DRIVE_DATASETS.items():
        key = (
            f"{BRONZE_PREFIX}google_drive_parquet/"
            f"{dataset}/Sheet1.parquet"
        )

        try:
            metadata = read_parquet_object(s3, key)
        except (BotoCoreError, pa.ArrowException, OSError, ValueError) as exc:
            add_check(
                checks,
                f"google_drive_{dataset}_readable",
                "FAILED",
                f"Unable to read {key}: {exc}",
            )
            continue

        actual_columns = set(metadata["columns"])
        schema_match = actual_columns == expected_columns
        results[dataset] = {
            "s3_key": key,
            "row_count": metadata["rows"],
            "columns": metadata["columns"],
            "schema_match": schema_match,
        }

        add_check(
            checks,
            f"google_drive_{dataset}_readable",
            "PASSED",
            f"Parquet file is readable; {metadata['rows']} rows.",
        )
        add_check(
            checks,
            f"google_drive_{dataset}_schema",
            "PASSED" if schema_match else "FAILED",
            {
                "missing_columns": sorted(expected_columns - actual_columns),
                "unexpected_columns": sorted(actual_columns - expected_columns),
            },
        )

    return results


def discover_s3_generations(objects, dataset):
    """Group partitioned Parquet files by their discovered generation prefix."""
    generations = {}

    for obj in objects:
        key = obj["Key"]
        match = PARTITION_PATTERN.search(key)
        if not match or match.group("dataset") != dataset:
            continue

        generation_prefix = key[:match.start()]
        partition = (
            f"{match.group('year')}-"
            f"{match.group('month')}-"
            f"{match.group('day')}"
        )
        generation = generations.setdefault(
            generation_prefix,
            {"objects": [], "partitions": set(), "last_modified": None},
        )
        generation["objects"].append(obj)
        generation["partitions"].add(partition)

        if (
            generation["last_modified"] is None
            or obj["LastModified"] > generation["last_modified"]
        ):
            generation["last_modified"] = obj["LastModified"]

    return generations


def validate_s3_datasets(s3, objects, checks):
    results = {}

    for dataset, expected_columns in S3_DATASETS.items():
        generations = discover_s3_generations(objects, dataset)

        if not generations:
            add_check(
                checks,
                f"s3_{dataset}_generation_present",
                "FAILED",
                "No partitioned Parquet generations were discovered.",
            )
            continue

        # Prefer the generation with the broadest observed partition coverage;
        # break ties by its most recent object modification time.
        selected_prefix, selected = max(
            generations.items(),
            key=lambda item: (
                len(item[1]["partitions"]),
                item[1]["last_modified"],
            ),
        )

        total_rows = 0
        schemas = []
        issues = []

        for obj in selected["objects"]:
            try:
                metadata = read_parquet_object(s3, obj["Key"])
                total_rows += metadata["rows"]
                actual_columns = set(metadata["columns"])
                schemas.append(tuple(metadata["columns"]))

                if actual_columns != expected_columns:
                    issues.append({
                        "key": obj["Key"],
                        "error": "Unexpected column set.",
                        "missing_columns": sorted(
                            expected_columns - actual_columns
                        ),
                        "unexpected_columns": sorted(
                            actual_columns - expected_columns
                        ),
                    })
            except (BotoCoreError, pa.ArrowException, OSError, ValueError) as exc:
                issues.append({
                    "key": obj["Key"],
                    "error": str(exc),
                })

        schema_consistent = (
            bool(schemas)
            and len(set(schemas)) == 1
            and all(set(schema) == expected_columns for schema in schemas)
        )
        readable = bool(selected["objects"]) and not issues

        generation_summaries = []
        for prefix, generation in sorted(
            generations.items(),
            key=lambda item: item[1]["last_modified"],
        ):
            generation_summaries.append({
                "prefix": prefix,
                "object_count": len(generation["objects"]),
                "partition_count": len(generation["partitions"]),
                "last_modified": generation["last_modified"].isoformat(),
                "selected": prefix == selected_prefix,
            })

        results[dataset] = {
            "selected_generation_prefix": selected_prefix,
            "generation_count": len(generations),
            "object_count": len(selected["objects"]),
            "partition_count": len(selected["partitions"]),
            "partitions": sorted(selected["partitions"]),
            "total_rows": total_rows,
            "schema_consistent": schema_consistent,
            "issues": issues,
            "generations": generation_summaries,
        }

        add_check(
            checks,
            f"s3_{dataset}_generation_discovery",
            "PASSED",
            {
                "generations_discovered": len(generations),
                "selected_generation": selected_prefix,
                "selection_rule": (
                    "Most observed partition dates; newest LastModified "
                    "breaks ties."
                ),
            },
        )
        add_check(
            checks,
            f"s3_{dataset}_parquet_readability",
            "PASSED" if readable else "FAILED",
            {
                "selected_generation": selected_prefix,
                "objects_checked": len(selected["objects"]),
                "issues": issues,
            },
        )
        add_check(
            checks,
            f"s3_{dataset}_schema",
            "PASSED" if schema_consistent else "FAILED",
            "All selected-generation files have the expected column set."
            if schema_consistent
            else "Selected-generation files have missing, unexpected, "
                 "or inconsistent columns.",
        )

    return results


def validate_bronze(job_results, conversion_result, run_id):
    s3 = boto3.client("s3")
    logger.info("Starting Bronze validation for run %s", run_id)

    objects = list_s3_objects(s3, BRONZE_PREFIX)
    checks = []

    inventory = [
        {
            "key": obj["Key"],
            "size_bytes": obj["Size"],
            "last_modified": obj["LastModified"].isoformat(),
        }
        for obj in objects
    ]

    postgres_results = validate_postgres(s3, objects, checks)
    drive_results = validate_google_drive(s3, checks)
    s3_results = validate_s3_datasets(s3, objects, checks)

    failed = [check for check in checks if check["status"] == "FAILED"]
    warnings = [check for check in checks if check["status"] == "WARNING"]

    manifest = {
        "project": "CDEBite",
        "layer": "Bronze",
        "run_id": str(run_id),
        "created_at_utc": datetime.now(UTC).isoformat(),
        "bucket": S3_BUCKET,
        "postgres_connection_id": POSTGRES_CONN_ID,
        "airbyte_jobs": job_results,
        "google_drive_conversion_result": conversion_result,
        "inventory": {
            "object_count": len(inventory),
            "total_size_bytes": sum(
                obj["size_bytes"] for obj in inventory
            ),
            "objects": inventory,
        },
        "datasets": {
            "postgres": postgres_results,
            "google_drive_parquet": drive_results,
            "s3_parquet": s3_results,
        },
        "validation": {
            "status": "FAILED" if failed else (
                "WARNING" if warnings else "PASSED"
            ),
            "total_checks": len(checks),
            "passed": sum(
                check["status"] == "PASSED" for check in checks
            ),
            "warnings": len(warnings),
            "failed": len(failed),
            "checks": checks,
        },
    }

    safe_run_id = re.sub(r"[^A-Za-z0-9_.=-]", "_", str(run_id))
    timestamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    manifest_key = (
        f"{BRONZE_PREFIX}_control/ingestion_manifest/"
        f"{timestamp}_{safe_run_id}.json"
    )

    s3.put_object(
        Bucket=S3_BUCKET,
        Key=manifest_key,
        Body=json.dumps(manifest, indent=2, default=str).encode("utf-8"),
        ContentType="application/json",
    )

    logger.info(
        "Bronze manifest written to s3://%s/%s",
        S3_BUCKET,
        manifest_key,
    )
    logger.info(
        "Bronze validation status: %s | Passed: %s | Warnings: %s | Failed: %s",
        manifest["validation"]["status"],
        manifest["validation"]["passed"],
        manifest["validation"]["warnings"],
        manifest["validation"]["failed"],
    )

    if failed:
        raise RuntimeError(
            f"Bronze validation failed: {len(failed)} check(s). "
            f"Manifest: s3://{S3_BUCKET}/{manifest_key}"
        )

    return {
        "status": manifest["validation"]["status"],
        "manifest_s3_uri": f"s3://{S3_BUCKET}/{manifest_key}",
        "passed": manifest["validation"]["passed"],
        "warnings": manifest["validation"]["warnings"],
    }
