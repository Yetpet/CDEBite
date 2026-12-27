
import logging
import os
import time
from datetime import UTC, datetime, timedelta

import requests
from airflow.sdk import dag, task
from airflow.sdk.bases.hook import BaseHook

logger = logging.getLogger(__name__)

CONNECTIONS = [
    "cdebite_postgres_to_s3_bronze",
    "cdebite_google_drive_to_s3_bronze",
    "cdebite_parquet_s3_to_s3_bronze",
]

POLL_INTERVAL = 20
JOB_TIMEOUT = 10800


@dag(
    dag_id="cdebite_bronze_ingestion",
    description="Orchestrate Bronze ingestion, Silver processing and warehouse builds",
    start_date=datetime(2026, 12, 20),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=4),
    },
    tags=["cdebite", "airbyte", "bronze"],
)
def cdebite_bronze_ingestion():

    @task
    def sync_connection(connection_name: str):
        connection = BaseHook.get_connection("airbyte_api")
        base_url = connection.host.rstrip("/")

        def get_token():
            response = requests.post(
                f"{base_url}/applications/token",
                json={
                    "client_id": connection.login,
                    "client_secret": connection.password,
                    "grant-type": "client_credentials",
                },
                timeout=30,
            )
            response.raise_for_status()
            return response.json()["access_token"]

        token = get_token()

        def api_request(method, endpoint, **kwargs):
            nonlocal token

            headers = kwargs.pop("headers", {})
            headers["Authorization"] = f"Bearer {token}"

            response = requests.request(
                method,
                f"{base_url}{endpoint}",
                headers=headers,
                timeout=30,
                **kwargs,
            )

            if response.status_code == 401:
                token = get_token()
                headers["Authorization"] = f"Bearer {token}"

                response = requests.request(
                    method,
                    f"{base_url}{endpoint}",
                    headers=headers,
                    timeout=30,
                    **kwargs,
                )

            response.raise_for_status()
            return response.json()

        result = api_request(
            "GET",
            "/connections",
            params={"limit": 100},
        )

        matches = [
            item for item in result.get("data", [])
            if item.get("name") == connection_name
        ]

        if len(matches) != 1:
            raise ValueError(
                f"Expected one connection named {connection_name}; "
                f"found {len(matches)}."
            )

        connection_id = matches[0]["connectionId"]

        logger.info("Starting sync: %s", connection_name)

        job = api_request(
            "POST",
            "/jobs",
            json={
                "connectionId": connection_id,
                "jobType": "sync",
            },
        )

        job_id = job.get("jobId", job.get("id"))

        if job_id is None:
            raise ValueError(f"No job ID returned: {job}")

        logger.info("Started Airbyte job %s", job_id)

        start_time = time.monotonic()

        while time.monotonic() - start_time < JOB_TIMEOUT:
            time.sleep(POLL_INTERVAL)

            job_status = api_request(
                "GET",
                f"/jobs/{job_id}",
            )

            status = job_status.get("status", "").lower()

            logger.info(
                "%s | Job %s | Status: %s",
                connection_name,
                job_id,
                status,
            )

            if status == "succeeded":
                logger.info("Sync completed: %s", connection_name)

                return {
                    "connection_name": connection_name,
                    "connection_id": connection_id,
                    "job_id": str(job_id),
                    "status": status,
                }

            if status in ("failed", "cancelled", "error"):
                raise RuntimeError(
                    f"Sync failed: {connection_name}, "
                    f"job {job_id}, status {status}"
                )

            if status not in (
                "pending", "queued", "running", "incomplete"
            ):
                raise RuntimeError(
                    f"Unexpected Airbyte job status: {status}"
                )

        raise TimeoutError(
            f"Sync timed out: {connection_name}, job {job_id}"
        )

    @task
    def convert_google_drive_to_parquet():
        import sys

        if "/opt/airflow" not in sys.path:
            sys.path.insert(0, "/opt/airflow")

        from ingestion.google_drive.convert_sheets_to_parquet import (
            convert_google_drive_files,
        )

        return convert_google_drive_files()

    @task
    def validate_bronze(
        postgres_result,
        google_drive_result,
        conversion_result,
        s3_parquet_result,
    ):
        import sys

        if "/opt/airflow" not in sys.path:
            sys.path.insert(0, "/opt/airflow")

        from airflow.operators.python import get_current_context

        from ingestion.bronze.validate_bronze import validate_bronze as run_validation

        context = get_current_context()

        job_results = {
            "postgres": postgres_result,
            "google_drive": google_drive_result,
            "s3_parquet": s3_parquet_result,
        }

        return run_validation(
            job_results=job_results,
            conversion_result=conversion_result,
            run_id=context["run_id"],
        )

    @task
    def process_silver(bronze_result):
        import json
        import subprocess
        import sys
        from pathlib import Path

        project_root = Path("/opt/airflow")
        silver_script = (
            project_root / "processing" / "silver" / "silver.py"
        )
        manifest_path = project_root / "silver_manifest.json"

        logger.info("Starting Silver layer processing")

        if bronze_result.get("status") != "PASSED":
            raise RuntimeError("Bronze validation did not pass.")

        manifest_uri = bronze_result.get("manifest_s3_uri")

        if not manifest_uri:
            raise ValueError("Bronze validation did not return a manifest URI.")

        # Prevent an earlier run's manifest from being reused.
        manifest_path.unlink(missing_ok=True)

        env = os.environ.copy()
        env["CDEBITE_BRONZE_MANIFEST_URI"] = manifest_uri

        subprocess.run(
            [sys.executable, str(silver_script)],
            check=True,
            cwd=str(project_root),
            env=env,
        )

        if not manifest_path.exists():
            raise FileNotFoundError(
                f"Silver manifest was not created: {manifest_path}"
            )

        with manifest_path.open(encoding="utf-8") as file:
            manifest = json.load(file)

        if manifest.get("layer") != "Silver":
            raise ValueError("Unexpected manifest layer.")

        validation = manifest.get("validation", {})

        if validation.get("status") != "PASSED":
            raise RuntimeError("Silver validation did not pass.")

        datasets = manifest.get("datasets", {})

        if len(datasets) != 12:
            raise ValueError(
                f"Expected 12 Silver datasets; found {len(datasets)}."
            )

        for name, details in datasets.items():
            if not details.get("s3_key"):
                raise ValueError(
                    f"Missing S3 key in Silver manifest: {name}"
                )

        result = {
            "bucket": manifest["bucket"],
            "manifest_path": str(manifest_path),
            "source_bronze_run_id": manifest.get("source_bronze_run_id"),
            "silver_run_id": manifest.get("silver_run_id"),
            "manifest_s3_uri": f"s3://{manifest['bucket']}/{manifest['manifest_s3_key']}",
            "dataset_count": len(datasets),
            "datasets": datasets,
        }

        logger.info(
            "Silver completed: %s datasets, %s checks passed.",
            len(datasets),
            validation.get("passed"),
        )

        return result

    @task
    def load_redshift(silver_result):
        import re
        import time
        from datetime import datetime

        import boto3

        bucket = silver_result["bucket"]
        datasets = silver_result["datasets"]
        silver_run_id = silver_result.get("silver_run_id")

        if not silver_run_id:
            raise ValueError("Silver result is missing silver_run_id.")

        run_suffix = re.sub(r"[^a-zA-Z0-9]", "", silver_run_id)[-16:].lower()
        if not run_suffix:
            raise ValueError("Silver run ID cannot produce a staging suffix.")

        redshift_role = (
            "arn:aws:iam::488880585840:role/"
            "cdebite-dev-redshift-role"
        )

        table_mapping = {
            "postgres.users": "raw.users",
            "postgres.restaurants": "raw.restaurants",
            "postgres.couriers": "raw.couriers",
            "postgres.orders": "raw.orders",
            "postgres.order_items": "raw.order_items",
            "postgres.payments": "raw.payments",
            "google_drive.courier_shifts_incentives": "raw.courier_shifts_incentives",
            "google_drive.marketing_campaigns_promos": "raw.marketing_campaigns_promos",
            "google_drive.restuarant_commission_contracts": "raw.restuarant_commission_contracts",
            "google_drive.support_refunds_disputes": "raw.support_refunds_disputes",
            "s3.app_events": "raw.app_events",
            "s3.driver_gps_pings": "raw.driver_gps_pings",
        }

        if set(datasets) != set(table_mapping):
            raise ValueError(
                "Silver manifest dataset names do not match "
                "the expected Redshift mapping."
            )

        copy_columns = {
            "postgres.users": ["user_id","full_name","email","phone_number","city","signup_at","account_status","updated_at","source_extracted_at"],
            "postgres.restaurants": ["restaurant_id","restaurant_name","cuisine_type","city","street_address","latitude","longitude","avg_prep_time_mins","is_active","created_at","updated_at","source_extracted_at"],
            "postgres.couriers": ["courier_id","full_name","phone_number","city","vehicle_type","created_at","source_extracted_at"],
            "postgres.orders": ["order_id","user_id","restaurant_id","delivery_latitude","delivery_longitude","courier_id","promo_code","order_status","subtotal_amount","delivery_fee","discount_amount","total_amount","placed_at","preparing_at","picked_up_at","delivered_at","cancelled_at","updated_at","source_extracted_at"],
            "postgres.order_items": ["order_item_id","order_id","item_name","item_category","quantity","unit_price","line_total","created_at","source_extracted_at"],
            "postgres.payments": ["payment_id","order_id","payment_method","payment_status","amount","currency","provider_txn_ref","attempt_number","created_at","updated_at","source_extracted_at"],
            "google_drive.courier_shifts_incentives": ["shift_id","courier_id","city","vehicle_type","shift_start_ts","shift_end_ts","base_hourly_rate","peak_bonus_per_order"],
            "google_drive.marketing_campaigns_promos": ["campaign_promo_id","campaign_name","promo_code","discount_type","discount_value","min_order_subtotal","start_date","end_date","target_city"],
            "google_drive.restuarant_commission_contracts": ["contract_id","restaurant_id","restaurant_name","commission_pct","onboarding_fee","effective_from","effective_to"],
            "google_drive.support_refunds_disputes": ["ticket_id","order_id","reason","refund_amount","status","created_at"],
            "s3.app_events": ["event_id","session_id","user_id","order_id","restaurant_id","event_name","event_timestamp","ingested_at","promo_code","device_platform","app_version","city","event_properties"],
            "s3.driver_gps_pings": ["ping_id","courier_id","order_id","ping_timestamp","received_at","latitude","longitude","speed_kmh","heading_deg","accuracy_m","courier_status","battery_pct"],
        }

        if set(copy_columns) != set(table_mapping):
            raise ValueError("COPY column mapping does not match table mapping.")

        redshift_data = boto3.client("redshift-data", region_name="eu-west-1")

        def wait_for_statement(statement_id, label):
            for _ in range(180):
                status = redshift_data.describe_statement(Id=statement_id)
                state = status["Status"]

                if state == "FINISHED":
                    return status

                if state in ("FAILED", "ABORTED"):
                    raise RuntimeError(
                        f"{label} failed: {status.get('Error', state)}"
                    )

                time.sleep(2)

            raise TimeoutError(f"{label} timed out: {statement_id}")

        def execute_statement(sql, label):
            response = redshift_data.execute_statement(
                WorkgroupName="cdebite-dev-workgroup",
                Database="dev",
                Sql=sql,
            )
            return wait_for_statement(response["Id"], label)

        def execute_transaction(sql_statements, label):
            if not sql_statements:
                return

            if len(sql_statements) > 40:
                raise ValueError(
                    f"{label} contains {len(sql_statements)} statements; "
                    "Redshift batch limit is 40."
                )

            response = redshift_data.batch_execute_statement(
                WorkgroupName="cdebite-dev-workgroup",
                Database="dev",
                Sqls=sql_statements,
                ExecutionMode="TRANSACTION",
            )
            return wait_for_statement(response["Id"], label)

        # Validate every manifest entry before creating or loading staging tables.
        validated_datasets = {}
        for dataset_name, table_name in table_mapping.items():
            dataset = datasets[dataset_name]
            s3_key = dataset.get("s3_key")
            row_count = dataset.get("row_count")

            if not isinstance(s3_key, str) or not s3_key.startswith("silver/runs/"):
                raise ValueError(
                    f"{dataset_name} does not reference a run-scoped Silver key: "
                    f"{s3_key!r}"
                )

            if str(silver_run_id) not in s3_key:
                raise ValueError(
                    f"{dataset_name} Silver key does not belong to "
                    f"Silver run {silver_run_id}: {s3_key}"
                )

            try:
                expected_rows = int(row_count)
            except (TypeError, ValueError):
                raise ValueError(
                    f"Invalid row_count for {dataset_name}: {row_count!r}"
                )

            if expected_rows < 0:
                raise ValueError(
                    f"Negative row_count for {dataset_name}: {expected_rows}"
                )

            validated_datasets[dataset_name] = {
                "s3_key": s3_key,
                "expected_rows": expected_rows,
                "target": table_name,
                "stage": f"raw_stage.stg_{table_name.split('.', 1)[1]}_{run_suffix}",
            }

        # Add the warehouse audit column without changing the Silver/Parquet schema.
        for dataset_name, details in validated_datasets.items():
            target_schema, target_table = details["target"].split(".", 1)
            exists_response = redshift_data.execute_statement(
                WorkgroupName="cdebite-dev-workgroup",
                Database="dev",
                Sql=(
                    "SELECT COUNT(*) FROM information_schema.columns "
                    f"WHERE table_schema = '{target_schema}' "
                    f"AND table_name = '{target_table}' "
                    "AND column_name = 'load_time'"
                ),
            )
            wait_for_statement(exists_response["Id"], f"Check load_time for {dataset_name}")
            exists_result = redshift_data.get_statement_result(Id=exists_response["Id"])
            has_load_time = int(exists_result["Records"][0][0].get("longValue", 0))
            if not has_load_time:
                execute_statement(
                    f'ALTER TABLE "{target_schema}"."{target_table}" ADD COLUMN load_time TIMESTAMP',
                    f"Add load_time to {dataset_name}",
                )

        # Parquet COPY maps by ordinal position. Validate source columns only;
        # load_time is a warehouse-generated column, not part of Silver Parquet.
        for dataset_name, details in validated_datasets.items():
            target_schema, target_table = details["target"].split(".", 1)
            metadata_response = redshift_data.execute_statement(
                WorkgroupName="cdebite-dev-workgroup",
                Database="dev",
                Sql=(
                    "SELECT column_name "
                    "FROM information_schema.columns "
                    f"WHERE table_schema = '{target_schema}' "
                    f"AND table_name = '{target_table}' "
                    "ORDER BY ordinal_position"
                ),
            )
            wait_for_statement(
                metadata_response["Id"],
                f"Inspect target column order for {dataset_name}",
            )
            metadata_result = redshift_data.get_statement_result(
                Id=metadata_response["Id"]
            )
            actual_columns = [
                record[0].get("stringValue")
                for record in metadata_result.get("Records", [])
            ]
            expected_columns = copy_columns[dataset_name]

            source_columns = [
                column for column in actual_columns
                if column.lower() != "load_time"
            ]
            if source_columns != expected_columns:
                raise RuntimeError(
                    f"Column order mismatch for {dataset_name}. "
                    f"Expected {expected_columns}; found {actual_columns}. "
                    "No production raw tables have been changed."
                )

        # Staging schema and tables are separate from production raw tables.
        execute_statement(
            'CREATE SCHEMA IF NOT EXISTS "raw_stage"',
            "Create staging schema",
        )

        for dataset_name, details in validated_datasets.items():
            stage_schema, stage_table = details["stage"].split(".", 1)
            target_schema, target_table = details["target"].split(".", 1)

            # A retry may encounter staging tables left by an earlier attempt.
            execute_statement(
                f'DROP TABLE IF EXISTS "{stage_schema}"."{stage_table}"',
                f"Reset staging table for {dataset_name}",
            )
            source_column_list = ", ".join(
                f'"{column}"' for column in copy_columns[dataset_name]
            )
            execute_statement(
                f'CREATE TABLE "{stage_schema}"."{stage_table}" '
                f'AS SELECT {source_column_list} '
                f'FROM "{target_schema}"."{target_table}" WHERE 1 = 0',
                f"Create staging table for {dataset_name}",
            )

        # Load and validate all 12 staging tables before touching raw tables.
        staged_counts = {}
        for dataset_name, details in validated_datasets.items():
            s3_uri = f"s3://{bucket}/{details['s3_key']}"
            stage_schema, stage_table = details["stage"].split(".", 1)
            # Redshift COPY from Parquet does not support a target
            # column list. The staging table is created LIKE the raw target,
            # and its column order is validated against the Silver mapping.
            copy_sql = (
                f'COPY "{stage_schema}"."{stage_table}" '
                f"FROM '{s3_uri}' "
                f"IAM_ROLE '{redshift_role}' "
                "FORMAT AS PARQUET"
            )

            logger.info(
                "Loading %s into staging table %s",
                dataset_name,
                details["stage"],
            )
            execute_statement(copy_sql, f"COPY {dataset_name} to staging")

            count_response = redshift_data.execute_statement(
                WorkgroupName="cdebite-dev-workgroup",
                Database="dev",
                Sql=(
                    f'SELECT COUNT(*) FROM "{stage_schema}"."{stage_table}"'
                ),
            )
            wait_for_statement(
                count_response["Id"],
                f"Count staged rows for {dataset_name}",
            )
            count_result = redshift_data.get_statement_result(
                Id=count_response["Id"]
            )
            count_field = count_result["Records"][0][0]
            actual_rows = int(
                count_field.get("longValue")
                if count_field.get("longValue") is not None
                else count_field.get("stringValue", "0")
            )

            expected_rows = details["expected_rows"]
            if actual_rows != expected_rows:
                raise RuntimeError(
                    f"Staging row count mismatch for {dataset_name}: "
                    f"expected {expected_rows}, staged {actual_rows}. "
                    "Production raw tables have not been changed."
                )

            staged_counts[dataset_name] = actual_rows
            logger.info(
                "%s staging validated: %s rows",
                dataset_name,
                actual_rows,
            )

        # One UTC batch timestamp shared by every row in all 12 raw tables.
        raw_load_time = datetime.now(UTC).replace(tzinfo=None).isoformat(
            sep=" ", timespec="microseconds"
        )

        # All 12 staging tables passed. Replace all 12 raw tables atomically.
        replacement_sql = []
        for dataset_name, details in validated_datasets.items():
            target_schema, target_table = details["target"].split(".", 1)
            stage_schema, stage_table = details["stage"].split(".", 1)
            columns = copy_columns[dataset_name]
            column_list = ", ".join(f'"{column}"' for column in columns)
            target_column_list = f'{column_list}, "load_time"'

            replacement_sql.append(
                f'DELETE FROM "{target_schema}"."{target_table}"'
            )
            replacement_sql.append(
                f'INSERT INTO "{target_schema}"."{target_table}" '
                f'({target_column_list}) '
                f"SELECT {column_list}, TIMESTAMP '{raw_load_time}' "
                f'FROM "{stage_schema}"."{stage_table}"'
            )

        execute_transaction(
            replacement_sql,
            "Atomic replacement of all 12 raw tables",
        )

        # Cleanup is deliberately post-commit and non-fatal: a cleanup issue
        # must not turn a successful production load into a failed task.
        cleanup_sql = []
        for details in validated_datasets.values():
            stage_schema, stage_table = details["stage"].split(".", 1)
            cleanup_sql.append(
                f'DROP TABLE IF EXISTS "{stage_schema}"."{stage_table}"'
            )

        try:
            execute_transaction(cleanup_sql, "Staging table cleanup")
        except Exception:
            logger.exception(
                "Raw replacement committed, but staging cleanup failed. "
                "The next run will use a different run-scoped staging suffix."
            )

        logger.info(
            "Redshift load completed: %s datasets, %s rows.",
            len(staged_counts),
            sum(staged_counts.values()),
        )

        return {
            "status": "PASSED",
            "silver_run_id": silver_run_id,
            "dataset_count": len(staged_counts),
            "total_rows": sum(staged_counts.values()),
            "load_time_utc": raw_load_time,
            "loaded_counts": staged_counts,
        }

    @task
    def run_dbt_build():
        import os
        import subprocess
        import tempfile
        from pathlib import Path

        import boto3
        import yaml

        project_dir = Path(
            "/opt/airflow/transformations/cdebite"
        )

        if not (project_dir / "dbt_project.yml").exists():
            raise FileNotFoundError(
                f"dbt project not found: {project_dir}"
            )

        host = (
            "cdebite-dev-workgroup.488880585840."
            "eu-west-1.redshift-serverless.amazonaws.com"
        )

        database = "dev"
        region = "eu-west-1"
        workgroup = "cdebite-dev-workgroup"

        session = boto3.Session(region_name=region)

        redshift_serverless = session.client(
            "redshift-serverless"
        )

        credentials = redshift_serverless.get_credentials(
            dbName=database,
            workgroupName=workgroup,
            durationSeconds=3600,
        )

        logger.info(
            "Redshift database user: %s",
            credentials["dbUser"],
        )

        profile = {
            "cdebite": {
                "target": "dev",
                "outputs": {
                    "dev": {
                        "type": "redshift",
                        "method": "database",
                        "host": host,
                        "port": 5439,
                        "user": credentials["dbUser"],
                        "password": credentials["dbPassword"],
                        "dbname": database,
                        "schema": "analytics",
                        "threads": 4,
                        "ra3_node": True,
                    }
                },
            }
        }

        with tempfile.TemporaryDirectory(
            prefix="cdebite_dbt_"
        ) as temp_dir:

            profiles_dir = Path(temp_dir)

            profiles_file = profiles_dir / "profiles.yml"

            logs_dir = profiles_dir / "logs"
            target_dir = profiles_dir / "target"

            logs_dir.mkdir(parents=True, exist_ok=True)
            target_dir.mkdir(parents=True, exist_ok=True)

            profiles_file.write_text(
                yaml.safe_dump(profile, sort_keys=False),
                encoding="utf-8",
            )

            env = os.environ.copy()

            env["DBT_PROFILES_DIR"] = str(profiles_dir)
            env["DBT_TARGET_PATH"] = str(target_dir)

            logger.info(
                "Starting dbt build against Redshift."
            )

            result = subprocess.run(
                [
                    "dbt",
                    "build",
                    "--project-dir",
                    str(project_dir),
                    "--profiles-dir",
                    str(profiles_dir),
                    "--log-path",
                    str(logs_dir),
                    "--target",
                    "dev",
                ],
                cwd=str(project_dir),
                env=env,
                capture_output=True,
                text=True,
                timeout=900,
                check=False,
            )

            if result.stdout:
                logger.info("dbt output:\n%s", result.stdout)

            if result.stderr:
                logger.info("dbt errors/output:\n%s", result.stderr)

            if result.returncode != 0:
                raise RuntimeError(
                    "dbt build failed. "
                    f"Exit code: {result.returncode}"
                )

            logger.info(
                "dbt build completed successfully."
            )

            return {
                "status": "PASSED",
                "command": "dbt build",
                "target": "dev",
                "project": "cdebite",
            }

    postgres = sync_connection.override(
        task_id="sync_postgres"
    )(CONNECTIONS[0])

    google_drive = sync_connection.override(
        task_id="sync_google_drive"
    )(CONNECTIONS[1])

    convert_drive = convert_google_drive_to_parquet()

    s3_parquet = sync_connection.override(
        task_id="sync_s3_parquet"
    )(CONNECTIONS[2])

    validation = validate_bronze(
        postgres,
        google_drive,
        convert_drive,
        s3_parquet,
    )

    silver = process_silver(validation)
    redshift_load = load_redshift(silver)

    dbt_build = run_dbt_build()

    postgres >> google_drive >> convert_drive >> s3_parquet
    s3_parquet >> validation >> silver
    silver >> redshift_load >> dbt_build

cdebite_bronze_ingestion()