
import subprocess
import tempfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

BUCKET = "cdebite-data-6163"
RUN_ID = "silver_20261227T000437424403Z"
PREFIX = f"silver/runs/{RUN_ID}/"

# Expected Redshift column order.
# These definitions must match the copy_columns mapping in the Airflow DAG.
EXPECTED = {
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


def main():
    passed = 0
    failures = []

    with tempfile.TemporaryDirectory() as temp:
        for dataset, expected_columns in EXPECTED.items():
            key = f"{PREFIX}{dataset.replace('.', '/')}/data.parquet"
            local_file = Path(temp) / f"{dataset.replace('.', '_')}.parquet"

            result = subprocess.run(
                [
                    "aws", "s3", "cp",
                    f"s3://{BUCKET}/{key}",
                    str(local_file),
                    "--profile", "default",
                    "--region", "eu-west-1",
                ],
                check=False,
                capture_output=True,
                text=True,
            )

            if result.returncode != 0:
                failures.append((dataset, "DOWNLOAD FAILED", result.stderr))
                continue

            try:
                actual_columns = pq.read_schema(local_file).names

                if actual_columns == expected_columns:
                    passed += 1
                    print(f"PASS  {dataset} ({len(actual_columns)} columns)")
                else:
                    failures.append((
                        dataset,
                        "COLUMN ORDER MISMATCH",
                        f"Expected: {expected_columns}\nActual:   {actual_columns}",
                    ))
            except (pa.ArrowException, OSError, ValueError) as exc:
                failures.append((dataset, "PARQUET READ FAILED", str(exc)))

    print("\n========== SILVER SCHEMA VALIDATION ==========")
    print(f"Total datasets: {len(EXPECTED)}")
    print(f"Passed: {passed}")
    print(f"Failed: {len(failures)}")

    for dataset, reason, detail in failures:
        print(f"\nFAIL: {dataset} — {reason}")
        print(detail)

    if failures:
        raise SystemExit(1)

    print("\nALL 12 DATASET COLUMN ORDERS PASSED.")


if __name__ == "__main__":
    main()
