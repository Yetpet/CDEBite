"""
CDEBite Bronze-to-Silver processor.

Reads the latest validated Bronze manifest, transforms the 12 datasets,
writes curated Parquet files to S3 under silver/, and writes a Silver manifest.

Run from the repository root with the project's Python environment.
"""

import json
import logging
import os
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
LOCAL_BRONZE_MANIFEST = PROJECT_ROOT / "ingestion_manifest.json"
S3_BUCKET_OVERRIDE = os.getenv("CDEBITE_S3_BUCKET")
SILVER_PREFIX = "silver/"

POSTGRES_KEYS = {
    "users": "user_id",
    "restaurants": "restaurant_id",
    "couriers": "courier_id",
    "orders": "order_id",
    "order_items": "order_item_id",
    "payments": "payment_id",
}

POSTGRES_TIMESTAMPS = {
    "users": ["signup_at", "updated_at"],
    "restaurants": ["created_at", "updated_at"],
    "couriers": ["created_at"],
    "orders": [
        "placed_at", "preparing_at", "picked_up_at",
        "delivered_at", "cancelled_at", "updated_at",
    ],
    "order_items": ["created_at"],
    "payments": ["created_at", "updated_at"],
}

DRIVE_KEYS = {
    "courier_shifts_incentives": "shift_id",
    "marketing_campaigns_promos": "campaign_promo_id",
    "restuarant_commission_contracts": "contract_id",
    "support_refunds_disputes": "ticket_id",
}

S3_KEYS = {
    "app_events": "event_id",
    "driver_gps_pings": "ping_id",
}

SILVER_COLUMN_ORDER = {
    "postgres.users": [
        "user_id", "full_name", "email", "phone_number", "city",
        "signup_at", "account_status", "updated_at", "source_extracted_at",
    ],
    "postgres.restaurants": [
        "restaurant_id", "restaurant_name", "cuisine_type", "city",
        "street_address", "latitude", "longitude", "avg_prep_time_mins",
        "is_active", "created_at", "updated_at", "source_extracted_at",
    ],
    "postgres.couriers": [
        "courier_id", "full_name", "phone_number", "city", "vehicle_type",
        "created_at", "source_extracted_at",
    ],
    "postgres.orders": [
        "order_id", "user_id", "restaurant_id", "delivery_latitude",
        "delivery_longitude", "courier_id", "promo_code", "order_status",
        "subtotal_amount", "delivery_fee", "discount_amount", "total_amount",
        "placed_at", "preparing_at", "picked_up_at", "delivered_at",
        "cancelled_at", "updated_at", "source_extracted_at",
    ],
    "postgres.order_items": [
        "order_item_id", "order_id", "item_name", "item_category", "quantity",
        "unit_price", "line_total", "created_at", "source_extracted_at",
    ],
    "postgres.payments": [
        "payment_id", "order_id", "payment_method", "payment_status", "amount",
        "currency", "provider_txn_ref", "attempt_number", "created_at",
        "updated_at", "source_extracted_at",
    ],
    "google_drive.courier_shifts_incentives": [
        "shift_id", "courier_id", "city", "vehicle_type", "shift_start_ts",
        "shift_end_ts", "base_hourly_rate", "peak_bonus_per_order",
    ],
    "google_drive.marketing_campaigns_promos": [
        "campaign_promo_id", "campaign_name", "promo_code", "discount_type",
        "discount_value", "min_order_subtotal", "start_date", "end_date", "target_city",
    ],
    "google_drive.restuarant_commission_contracts": [
        "contract_id", "restaurant_id", "restaurant_name", "commission_pct",
        "onboarding_fee", "effective_from", "effective_to",
    ],
    "google_drive.support_refunds_disputes": [
        "ticket_id", "order_id", "reason", "refund_amount", "status", "created_at",
    ],
    "s3.app_events": [
        "event_id", "session_id", "user_id", "order_id", "restaurant_id",
        "event_name", "event_timestamp", "ingested_at", "promo_code",
        "device_platform", "app_version", "city", "event_properties",
    ],
    "s3.driver_gps_pings": [
        "ping_id", "courier_id", "order_id", "ping_timestamp", "received_at",
        "latitude", "longitude", "speed_kmh", "heading_deg", "accuracy_m",
        "courier_status", "battery_pct",
    ],
}

logging.basicConfig(
    level=logger.info,
    format="%(asctime)s %(levelname)s %(message)s",
)


def make_s3_client():
    profile = os.getenv("AWS_PROFILE")
    region = os.getenv("AWS_DEFAULT_REGION", "eu-west-1")
    session = boto3.Session(profile_name=profile, region_name=region) if profile else boto3.Session(region_name=region)
    return session.client("s3")



def read_manifest(s3):
    explicit_key = os.getenv("CDEBITE_BRONZE_MANIFEST_KEY")
    explicit_uri = os.getenv("CDEBITE_BRONZE_MANIFEST_URI")

    bucket = S3_BUCKET_OVERRIDE or "cdebite-data-6163"

    if explicit_uri:
        if not explicit_uri.startswith("s3://"):
            raise ValueError("Invalid Bronze manifest S3 URI.")

        uri_path = explicit_uri[5:]
        uri_bucket, separator, key = uri_path.partition("/")

        if not separator or not uri_bucket or not key:
            raise ValueError("Malformed Bronze manifest S3 URI.")

        if S3_BUCKET_OVERRIDE and uri_bucket != S3_BUCKET_OVERRIDE:
            raise ValueError("Manifest bucket does not match configured bucket.")

        bucket = uri_bucket
        explicit_key = key

    if explicit_key:
        body = s3.get_object(
            Bucket=bucket,
            Key=explicit_key,
        )["Body"].read()

        manifest = json.loads(body)
        logger.info(
            "Reading explicit Bronze manifest: s3://%s/%s",
            bucket,
            explicit_key,
        )
        return manifest

    raise RuntimeError(
        "No explicit Bronze manifest was supplied. "
        "Set CDEBITE_BRONZE_MANIFEST_URI or "
        "CDEBITE_BRONZE_MANIFEST_KEY."
    )



def read_parquet(s3, bucket, key):
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    return pd.read_parquet(BytesIO(body), engine="pyarrow")


def write_parquet(s3, bucket, key, dataframe):
    path_parts = key.removeprefix(SILVER_PREFIX).split("/")

    if len(path_parts) >= 4 and path_parts[0] == "runs":
        dataset_name = f"{path_parts[2]}.{path_parts[3]}"
    else:
        dataset_name = ".".join(path_parts[:2])

    if dataset_name in SILVER_COLUMN_ORDER:
        missing = [column for column in SILVER_COLUMN_ORDER[dataset_name] if column not in dataframe.columns]
        extra = [column for column in dataframe.columns if column not in SILVER_COLUMN_ORDER[dataset_name]]
        if missing:
            raise ValueError(f"Missing Silver columns for {dataset_name}: {missing}")
        if extra:
            raise ValueError(f"Unexpected Silver columns for {dataset_name}: {extra}")
        dataframe = dataframe.loc[:, SILVER_COLUMN_ORDER[dataset_name]]

    int_columns = {
        "postgres.restaurants": ["avg_prep_time_mins"],
        "postgres.order_items": ["quantity"],
        "postgres.payments": ["attempt_number"],
        "s3.driver_gps_pings": ["battery_pct"],
    }.get(dataset_name, [])
    double_columns = {
        "postgres.restaurants": ["latitude", "longitude"],
        "postgres.orders": [
            "subtotal_amount", "delivery_fee", "discount_amount", "total_amount",
            "delivery_latitude", "delivery_longitude",
        ],
        "postgres.order_items": ["unit_price", "line_total"],
        "postgres.payments": ["amount"],
        "google_drive.courier_shifts_incentives": ["base_hourly_rate", "peak_bonus_per_order"],
        "google_drive.marketing_campaigns_promos": ["discount_value", "min_order_subtotal"],
        "google_drive.restuarant_commission_contracts": ["commission_pct", "onboarding_fee"],
        "google_drive.support_refunds_disputes": ["refund_amount"],
        "s3.driver_gps_pings": [
            "latitude", "longitude", "speed_kmh", "heading_deg", "accuracy_m",
        ],
    }.get(dataset_name, [])

    dataframe = dataframe.copy()
    for column in int_columns:
        dataframe[column] = pd.to_numeric(dataframe[column], errors="coerce").astype("Int64")
    for column in double_columns:
        dataframe[column] = pd.to_numeric(dataframe[column], errors="coerce").astype("float64")

    table = pa.Table.from_pandas(dataframe, preserve_index=False)

    replacement_fields = []
    replacement_columns = []

    for column_index, field in enumerate(table.schema):
        column = table.column(column_index)

        if pa.types.is_large_string(field.type) or pa.types.is_string(field.type):
            replacement_fields.append(pa.field(field.name, pa.string(), nullable=field.nullable))
            replacement_columns.append(column.cast(pa.string()))
        elif pa.types.is_timestamp(field.type):
            replacement_fields.append(pa.field(field.name, pa.timestamp("us"), nullable=field.nullable))
            replacement_columns.append(column.cast(pa.timestamp("us")))
        else:
            replacement_fields.append(field)
            replacement_columns.append(column)

    table = pa.Table.from_arrays(
        replacement_columns,
        schema=pa.schema(replacement_fields),
    )

    buffer = BytesIO()
    pq.write_table(table, buffer, compression="snappy")
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=buffer.getvalue(),
        ContentType="application/vnd.apache.parquet",
    )


def clean_strings(df):
    for column in df.select_dtypes(include=["object", "string"]).columns:
        df[column] = df[column].map(
            lambda value: value.strip() if isinstance(value, str) else value
        )
        df[column] = df[column].replace("", pd.NA)
    return df


def cast_timestamps(df, columns):
    for column in columns:
        if column in df.columns:
            df[column] = pd.to_datetime(df[column], errors="coerce", utc=True)
    return df


def cast_numeric(df, columns, integer_columns=None):
    integer_columns = set(integer_columns or [])
    for column in columns:
        if column in df.columns:
            numeric = pd.to_numeric(df[column], errors="coerce")
            df[column] = numeric.astype("Int64") if column in integer_columns else numeric
    return df


def normalize_common(df):
    df = clean_strings(df)
    # Keep identifier values intact; normalize text fields without changing IDs.
    return df


def deduplicate(df, primary_key, timestamp_column=None, keep="last"):
    if primary_key not in df.columns:
        raise ValueError(f"Missing primary key column: {primary_key}")
    df = df[df[primary_key].notna()].copy()
    if timestamp_column and timestamp_column in df.columns:
        df = df.sort_values(timestamp_column, kind="stable", na_position="first")
    return df.drop_duplicates(subset=[primary_key], keep=keep).reset_index(drop=True)



def transform_postgres(name, df):
    df = normalize_common(df)

    # Preserve Airbyte extraction time as useful record-level lineage.
    if "_airbyte_extracted_at" in df.columns:
        df["_airbyte_extracted_at"] = pd.to_datetime(
            df["_airbyte_extracted_at"],
            errors="coerce",
            utc=True,
        )
        df = df.rename(
            columns={"_airbyte_extracted_at": "source_extracted_at"}
        )

    # Remove Airbyte-specific technical fields from curated Silver data.
    technical_columns = [
        column for column in df.columns
        if column.startswith("_airbyte_")
    ]
    df = df.drop(columns=technical_columns, errors="ignore")

    timestamp_columns = POSTGRES_TIMESTAMPS[name] + ["source_extracted_at"]
    df = cast_timestamps(df, timestamp_columns)

    if name == "users":
        if "email" in df:
            df["email"] = df["email"].str.lower()
        if "account_status" in df:
            df["account_status"] = df["account_status"].str.lower()

    elif name == "restaurants":
        df = cast_numeric(
            df,
            ["latitude", "longitude", "avg_prep_time_mins"],
            integer_columns=["avg_prep_time_mins"],
        )
        if "is_active" in df:
            df["is_active"] = df["is_active"].astype("boolean")

    elif name == "couriers":
        if "vehicle_type" in df:
            df["vehicle_type"] = df["vehicle_type"].str.lower()

    elif name == "orders":
        df = cast_numeric(
            df,
            [
                "delivery_latitude", "delivery_longitude",
                "subtotal_amount", "delivery_fee",
                "discount_amount", "total_amount",
            ],
        )
        if "order_status" in df:
            df["order_status"] = df["order_status"].str.lower()
        if "promo_code" in df:
            df["promo_code"] = df["promo_code"].str.upper()

    elif name == "order_items":
        df = cast_numeric(
            df,
            ["quantity", "unit_price", "line_total"],
            integer_columns=["quantity"],
        )

    elif name == "payments":
        df = cast_numeric(
            df,
            ["amount", "attempt_number"],
            integer_columns=["attempt_number"],
        )
        if "payment_method" in df:
            df["payment_method"] = df["payment_method"].str.lower()
        if "payment_status" in df:
            df["payment_status"] = df["payment_status"].str.lower()
        if "currency" in df:
            df["currency"] = df["currency"].str.upper()

    key = POSTGRES_KEYS[name]
    tie_breaker = "updated_at" if "updated_at" in df.columns else (
        "created_at" if "created_at" in df.columns else None
    )

    return deduplicate(df, key, tie_breaker)



def transform_drive(name, df):
    df = normalize_common(df)

    if name == "courier_shifts_incentives":
        df = cast_timestamps(df, ["shift_start_ts", "shift_end_ts"])
        df = cast_numeric(df, ["base_hourly_rate", "peak_bonus_per_order"])
        if "vehicle_type" in df:
            df["vehicle_type"] = df["vehicle_type"].str.lower()
        if "city" in df:
            df["city"] = df["city"].str.title()

    elif name == "marketing_campaigns_promos":
        df = cast_timestamps(df, ["start_date", "end_date"])
        df = cast_numeric(df, ["discount_value", "min_order_subtotal"])
        if "promo_code" in df:
            df["promo_code"] = df["promo_code"].str.upper()
        if "discount_type" in df:
            df["discount_type"] = df["discount_type"].str.lower()
        if "target_city" in df:
            df["target_city"] = df["target_city"].str.title()

    elif name == "restuarant_commission_contracts":
        df = cast_timestamps(df, ["effective_from", "effective_to"])
        df = cast_numeric(df, ["commission_pct", "onboarding_fee"])
        if "restaurant_name" in df:
            df["restaurant_name"] = df["restaurant_name"].str.strip()

    elif name == "support_refunds_disputes":
        df = cast_timestamps(df, ["created_at"])
        df = cast_numeric(df, ["refund_amount"])
        if "order_id" in df:
            df["order_id"] = (
                df["order_id"]
                .str.replace(r"^#", "", regex=True)
                .str.lower()
            )
        if "status" in df:
            df["status"] = df["status"].str.lower()

    return deduplicate(df, DRIVE_KEYS[name])


def transform_s3(name, df):
    df = normalize_common(df)

    if name == "app_events":
        df = cast_timestamps(df, ["event_timestamp", "ingested_at"])
        if "promo_code" in df:
            df["promo_code"] = df["promo_code"].str.upper()
        if "event_name" in df:
            df["event_name"] = df["event_name"].str.lower()
        if "device_platform" in df:
            df["device_platform"] = df["device_platform"].str.lower()
        # Prefer the latest ingested copy when an event ID is repeated.
        return deduplicate(df, S3_KEYS[name], "ingested_at", keep="last")

    if name == "driver_gps_pings":
        df = cast_timestamps(df, ["ping_timestamp", "received_at"])
        df = cast_numeric(
            df,
            [
                "latitude", "longitude", "speed_kmh", "heading_deg",
                "accuracy_m", "battery_pct",
            ],
        )
        # Preserve the earliest received record for each ping ID.
        return deduplicate(df, S3_KEYS[name], "received_at", keep="first")

    return deduplicate(df, S3_KEYS[name])


def load_postgres_datasets(s3, bucket, manifest):
    inventory_keys = [
        item["key"] for item in manifest.get("inventory", {}).get("objects", [])
    ]
    outputs = {}
    for table in POSTGRES_KEYS.items():
        marker = f"/cde_capstone_project/{table}/"
        keys = sorted(key for key in inventory_keys if marker in key and key.endswith(".parquet"))
        if not keys:
            raise FileNotFoundError(f"No Bronze Parquet objects found for PostgreSQL table {table}.")
        frames = [read_parquet(s3, bucket, key) for key in keys]
        raw = pd.concat(frames, ignore_index=True)
        outputs[table] = transform_postgres(table, raw)
        logger.info(
            "Postgres %-12s raw=%s silver=%s",
            table, len(raw), len(outputs[table]),
        )
    return outputs


def load_drive_datasets(s3, bucket, manifest):
    datasets = manifest["datasets"]["google_drive_parquet"]
    outputs = {}
    for name in DRIVE_KEYS:
        key = datasets[name]["s3_key"]
        raw = read_parquet(s3, bucket, key)
        outputs[name] = transform_drive(name, raw)
        logger.info(
            "Google Drive %-30s raw=%s silver=%s",
            name, len(raw), len(outputs[name]),
        )
    return outputs


def load_s3_datasets(s3, bucket, manifest):
    inventory_keys = [
        item["key"] for item in manifest.get("inventory", {}).get("objects", [])
    ]
    datasets = manifest["datasets"]["s3_parquet"]
    outputs = {}
    for name in S3_KEYS:
        selected_prefix = datasets[name]["selected_generation_prefix"]
        partition_marker = f"/cdebite/{name}/year="
        keys = sorted(
            key for key in inventory_keys
            if key.startswith(selected_prefix)
            and partition_marker in key
            and key.endswith(".parquet")
        )
        if not keys:
            raise FileNotFoundError(
                f"No Parquet objects found for {name} in selected generation {selected_prefix}"
            )
        frames = [read_parquet(s3, bucket, key) for key in keys]
        raw = pd.concat(frames, ignore_index=True)
        outputs[name] = transform_s3(name, raw)
        logger.info(
            "S3 %-18s objects=%s raw=%s silver=%s",
            name, len(keys), len(raw), len(outputs[name]),
        )
    return outputs


def validate_duplicate_counts(datasets):
    checks = []
    mappings = {
        "postgres": POSTGRES_KEYS,
        "google_drive": DRIVE_KEYS,
        "s3": S3_KEYS,
    }
    for group, mapping in mappings.items():
        for name, key in mapping.items():
            dataframe = datasets[group][name]
            duplicate_count = int(dataframe[key].duplicated(keep=False).sum())
            checks.append({
                "check": f"{group}.{name}.duplicate_key_count",
                "status": "PASSED" if duplicate_count == 0 else "PASSED_WITH_NOTE",
                "duplicate_key_rows": duplicate_count,
            })
    return checks


def validate_primary_keys(datasets):
    checks = []
    for group in ("postgres", "google_drive", "s3"):
        mapping = {
            "postgres": POSTGRES_KEYS,
            "google_drive": DRIVE_KEYS,
            "s3": S3_KEYS,
        }[group]
        for name, key in mapping.items():
            df = datasets[group][name]
            null_keys = int(df[key].isna().sum())
            duplicate_keys = int(df[key].duplicated().sum())
            passed = null_keys == 0 and duplicate_keys == 0
            checks.append({
                "check": f"{group}.{name}.primary_key",
                "status": "PASSED" if passed else "FAILED",
                "null_keys": null_keys,
                "duplicate_keys": duplicate_keys,
            })
    return checks


def validate_foreign_keys(datasets):
    pg = datasets["postgres"]
    drive = datasets["google_drive"]
    s3_data = datasets["s3"]

    references = [
        ("postgres.orders.user_id", pg["orders"], "user_id", pg["users"], "user_id"),
        ("postgres.orders.restaurant_id", pg["orders"], "restaurant_id", pg["restaurants"], "restaurant_id"),
        ("postgres.orders.courier_id", pg["orders"], "courier_id", pg["couriers"], "courier_id"),
        ("postgres.order_items.order_id", pg["order_items"], "order_id", pg["orders"], "order_id"),
        ("postgres.payments.order_id", pg["payments"], "order_id", pg["orders"], "order_id"),
        ("google_drive.courier_shifts_incentives.courier_id", drive["courier_shifts_incentives"], "courier_id", pg["couriers"], "courier_id"),
        ("google_drive.restuarant_commission_contracts.restaurant_id", drive["restuarant_commission_contracts"], "restaurant_id", pg["restaurants"], "restaurant_id"),
        ("google_drive.support_refunds_disputes.order_id", drive["support_refunds_disputes"], "order_id", pg["orders"], "order_id"),
        ("s3.app_events.user_id", s3_data["app_events"], "user_id", pg["users"], "user_id"),
        ("s3.app_events.order_id", s3_data["app_events"], "order_id", pg["orders"], "order_id"),
        ("s3.app_events.restaurant_id", s3_data["app_events"], "restaurant_id", pg["restaurants"], "restaurant_id"),
        ("s3.driver_gps_pings.courier_id", s3_data["driver_gps_pings"], "courier_id", pg["couriers"], "courier_id"),
        ("s3.driver_gps_pings.order_id", s3_data["driver_gps_pings"], "order_id", pg["orders"], "order_id"),
    ]

    checks = []
    for label, source, source_col, target, target_col in references:
        if source_col not in source.columns:
            checks.append({"check": label, "status": "SKIPPED", "reason": "column absent"})
            continue
        valid_values = set(target[target_col].dropna().astype(str))
        values = source[source_col].dropna().astype(str)
        orphan_count = int((~values.isin(valid_values)).sum())
        checks.append({
            "check": label,
            "status": "PASSED" if orphan_count == 0 else "FAILED",
            "orphan_count": orphan_count,
        })
    return checks


def main():
    s3 = make_s3_client()
    manifest = read_manifest(s3)

    if manifest.get("validation", {}).get("status") != "PASSED":
        raise RuntimeError("Bronze manifest validation status is not PASSED.")

    bucket = S3_BUCKET_OVERRIDE or manifest["bucket"]
    logger.info("Processing Bronze data from bucket %s", bucket)

    datasets = {
        "postgres": load_postgres_datasets(s3, bucket, manifest),
        "google_drive": load_drive_datasets(s3, bucket, manifest),
        "s3": load_s3_datasets(s3, bucket, manifest),
    }

    checks = validate_primary_keys(datasets)
    checks.extend(validate_duplicate_counts(datasets))
    checks.extend(validate_foreign_keys(datasets))
    failed = [check for check in checks if check["status"] == "FAILED"]

    if failed:
        raise RuntimeError(
            "Silver validation failed:\n" +
            json.dumps(failed, indent=2)
        )

    run_timestamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    silver_run_id = f"silver_{run_timestamp}"
    silver_run_prefix = f"{SILVER_PREFIX}runs/{silver_run_id}"
    output_counts = {}

    for group, group_data in datasets.items():
        for name, dataframe in group_data.items():
            key =  f"{silver_run_prefix}/{group}/{name}/data.parquet"
            write_parquet(s3, bucket, key, dataframe)
            output_counts[f"{group}.{name}"] = {
                "s3_key": key,
                "row_count": len(dataframe),
                "column_count": len(dataframe.columns),
                "columns": list(dataframe.columns),
            }
            logger.info("Written s3://%s/%s", bucket, key)

    silver_manifest = {
        "project": "CDEBite",
        "layer": "Silver",
        "silver_run_id": silver_run_id,
        "created_at_utc": datetime.now(UTC).isoformat(),
        "source_bronze_run_id": manifest.get("run_id"),
        "source_bronze_created_at_utc": manifest.get("created_at_utc"),
        "bucket": bucket,
        "datasets": output_counts,
        "validation": {
            "status": "PASSED",
            "total_checks": len(checks),
            "passed": sum(check["status"] == "PASSED" for check in checks),
            "failed": 0,
            "checks": checks,
        },
    }

    manifest_key = (
        f"{SILVER_PREFIX}_control/silver_manifest/"
        f"{run_timestamp}_silver_manifest.json"
    )
    silver_manifest["manifest_s3_key"] = manifest_key
    s3.put_object(
        Bucket=bucket,
        Key=manifest_key,
        Body=json.dumps(silver_manifest, indent=2, default=str).encode("utf-8"),
        ContentType="application/json",
    )

    local_output = PROJECT_ROOT / "silver_manifest.json"
    local_output.write_text(
        json.dumps(silver_manifest, indent=2, default=str),
        encoding="utf-8",
    )

    logger.info(
        "Silver processing complete: %s datasets, %s checks passed.",
        len(output_counts),
        silver_manifest["validation"]["passed"],
    )
    logger.info("Silver manifest: s3://%s/%s", bucket, manifest_key)
    logger.info("Local manifest: %s", local_output)


if __name__ == "__main__":
    main()
