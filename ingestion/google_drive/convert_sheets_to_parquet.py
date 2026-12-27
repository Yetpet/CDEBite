
import logging
import os
import re
from datetime import UTC, datetime
from io import BytesIO
from pathlib import PurePosixPath

import boto3
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

S3_BUCKET = os.getenv("CDEBITE_S3_BUCKET", "cdebite-data-6163")

SOURCE_PREFIX = "bronze/google_drive/"
DESTINATION_PREFIX = "bronze/google_drive_parquet/"

SUPPORTED_EXTENSIONS = {".xlsx", ".xlsm"}

EXPECTED_WORKBOOKS = {
    "courier_shifts_incentives",
    "marketing_campaigns_promos",
    "restuarant_commission_contracts",
    "support_refunds_disputes",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def get_s3_client():
    """Create an S3 client using the active AWS credential chain."""
    return boto3.client("s3")


def discover_spreadsheet_files():
    """
    Find the latest uploaded copy of each expected workbook.

    Airbyte stores files under timestamped run folders. The latest
    LastModified object is selected when multiple copies exist.
    """
    s3 = get_s3_client()
    paginator = s3.get_paginator("list_objects_v2")

    latest_files = {}

    for page in paginator.paginate(
        Bucket=S3_BUCKET,
        Prefix=SOURCE_PREFIX,
    ):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            path = PurePosixPath(key)

            if path.suffix.lower() not in SUPPORTED_EXTENSIONS:
                continue

            workbook_name = path.stem.lower()

            if workbook_name not in EXPECTED_WORKBOOKS:
                logger.warning("Ignoring unexpected workbook: %s", key)
                continue

            current = latest_files.get(workbook_name)

            if current is None or obj["LastModified"] > current["LastModified"]:
                latest_files[workbook_name] = obj

    missing = EXPECTED_WORKBOOKS - set(latest_files)

    if missing:
        raise FileNotFoundError(
            f"Expected workbooks missing from {SOURCE_PREFIX}: "
            f"{sorted(missing)}"
        )

    selected_files = [
        latest_files[name]["Key"]
        for name in sorted(EXPECTED_WORKBOOKS)
    ]

    logger.info(
        "Selected %s latest workbook copies: %s",
        len(selected_files),
        selected_files,
    )

    return selected_files


def normalise_mixed_columns(dataframe):
    """Make mixed object columns safe for Parquet serialization."""
    for column in dataframe.columns:
        if dataframe[column].dtype != "object":
            continue

        values = dataframe[column].dropna()
        types = {type(value) for value in values}

        if len(types) <= 1:
            continue

        if all(
            isinstance(value, (int, float))
            and not isinstance(value, bool)
            for value in values
        ):
            dataframe[column] = pd.to_numeric(
                dataframe[column],
                errors="coerce",
            )
        else:
            dataframe[column] = dataframe[column].map(
                lambda value: (
                    None if pd.isna(value) else str(value)
                )
            )

    return dataframe


def convert_workbook_to_parquet(source_key):
    """Convert every worksheet in a workbook to a stable Parquet key."""
    s3 = get_s3_client()

    logger.info("Processing s3://%s/%s", S3_BUCKET, source_key)

    response = s3.get_object(
        Bucket=S3_BUCKET,
        Key=source_key,
    )

    workbook_data = BytesIO(response["Body"].read())
    source_path = PurePosixPath(source_key)

    converted_sheets = 0

    with pd.ExcelFile(
        workbook_data,
        engine="openpyxl",
    ) as excel_file:

        for sheet_name in excel_file.sheet_names:
            dataframe = pd.read_excel(
                excel_file,
                sheet_name=sheet_name,
            )

            if dataframe.columns.duplicated().any():
                raise ValueError(
                    f"Duplicate column names found in {source_key}, "
                    f"worksheet: {sheet_name}"
                )

            dataframe = normalise_mixed_columns(dataframe)

            safe_sheet_name = re.sub(
                r'[\\/:*?"<>|]',
                "_",
                sheet_name,
            ).strip()

            output_key = (
                f"{DESTINATION_PREFIX}"
                f"{source_path.stem}/"
                f"{safe_sheet_name}.parquet"
            )

            table = pa.Table.from_pandas(
                dataframe,
                preserve_index=False,
            )

            metadata = dict(table.schema.metadata or {})

            metadata.update({
                b"source_file": source_path.name.encode("utf-8"),
                b"source_s3_key": source_key.encode("utf-8"),
                b"worksheet_name": sheet_name.encode("utf-8"),
                b"conversion_timestamp_utc": datetime.now(
                    UTC
                ).isoformat().encode("utf-8"),
                b"row_count": str(len(dataframe)).encode("utf-8"),
                b"column_count": str(len(dataframe.columns)).encode("utf-8"),
            })

            table = table.replace_schema_metadata(metadata)

            parquet_buffer = BytesIO()

            pq.write_table(
                table,
                parquet_buffer,
                compression="snappy",
            )

            parquet_buffer.seek(0)

            s3.put_object(
                Bucket=S3_BUCKET,
                Key=output_key,
                Body=parquet_buffer.getvalue(),
                ContentType="application/octet-stream",
            )

            logger.info(
                "Converted %s | worksheet=%s | rows=%s | columns=%s | output=%s",
                source_path.name,
                sheet_name,
                len(dataframe),
                len(dataframe.columns),
                output_key,
            )

            converted_sheets += 1

    logger.info(
        "Completed workbook %s: %s worksheets converted.",
        source_path.name,
        converted_sheets,
    )

    return converted_sheets


def convert_google_drive_files():
    """Discover and convert all expected Google Drive workbooks."""
    files = discover_spreadsheet_files()

    successful = 0
    failed = []

    for source_key in files:
        try:
            convert_workbook_to_parquet(source_key)
            successful += 1

        except Exception:
            failed.append(source_key)
            logger.exception("Failed to process: %s", source_key)

    logger.info(
        "Conversion summary: %s successful, %s failed.",
        successful,
        len(failed),
    )

    if failed:
        raise RuntimeError(
            f"Conversion failed for {len(failed)} workbook(s): {failed}"
        )

    return successful


if __name__ == "__main__":
    convert_google_drive_files()
