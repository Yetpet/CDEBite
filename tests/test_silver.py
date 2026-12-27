import pandas as pd

from processing.silver.silver import (
    transform_drive,
    transform_s3,
    validate_duplicate_counts,
    validate_primary_keys,
)


def test_gps_deduplication_keeps_earliest_received_record():
    data = pd.DataFrame(
        {
            "ping_id": ["ping-1", "ping-1", "ping-2"],
            "received_at": [
                "2026-10-01T00:02:00Z",
                "2026-10-01T00:01:00Z",
                "2026-10-01T00:03:00Z",
            ],
        }
    )

    result = transform_s3("driver_gps_pings", data)

    assert result["ping_id"].tolist() == ["ping-1", "ping-2"]
    assert str(result.loc[0, "received_at"]) == "2026-10-01 00:01:00+00:00"


def test_support_refund_order_id_is_normalized():
    data = pd.DataFrame(
        {
            "ticket_id": ["ticket-1"],
            "order_id": ["#ABC-123"],
            "status": ["Open"],
            "refund_amount": ["12.50"],
            "created_at": ["2026-10-01T00:00:00Z"],
        }
    )

    result = transform_drive("support_refunds_disputes", data)

    assert result.loc[0, "order_id"] == "abc-123"
    assert result.loc[0, "status"] == "open"
    assert result.loc[0, "refund_amount"] == 12.5


def test_app_event_deduplication_keeps_latest_ingested_record():
    data = pd.DataFrame(
        {
            "event_id": ["event-1", "event-1", "event-2"],
            "ingested_at": [
                "2026-10-01T00:02:00Z",
                "2026-10-01T00:03:00Z",
                "2026-10-01T00:04:00Z",
            ],
            "event_name": ["Order_Placed", "order_placed", "app_opened"],
            "promo_code": ["SAVE10", "save10", None],
        }
    )

    result = transform_s3("app_events", data)

    assert result["event_id"].tolist() == ["event-1", "event-2"]
    assert result.loc[0, "event_name"] == "order_placed"
    assert result.loc[0, "promo_code"] == "SAVE10"


def test_duplicate_and_primary_key_checks_report_failures():
    datasets = {
        "postgres": {
            "users": pd.DataFrame({"user_id": ["u1", "u1"]}),
            "restaurants": pd.DataFrame({"restaurant_id": ["r1"]}),
            "couriers": pd.DataFrame({"courier_id": ["c1"]}),
            "orders": pd.DataFrame({"order_id": ["o1"]}),
            "order_items": pd.DataFrame({"order_item_id": ["oi1"]}),
            "payments": pd.DataFrame({"payment_id": ["p1"]}),
        },
        "google_drive": {
            "courier_shifts_incentives": pd.DataFrame({"shift_id": ["s1"]}),
            "marketing_campaigns_promos": pd.DataFrame({"campaign_promo_id": ["m1"]}),
            "restuarant_commission_contracts": pd.DataFrame({"contract_id": ["cc1"]}),
            "support_refunds_disputes": pd.DataFrame({"ticket_id": ["t1"]}),
        },
        "s3": {
            "app_events": pd.DataFrame({"event_id": ["e1"]}),
            "driver_gps_pings": pd.DataFrame({"ping_id": ["gps1"]}),
        },
    }

    duplicate_checks = validate_duplicate_counts(datasets)
    primary_key_checks = validate_primary_keys(datasets)

    assert duplicate_checks[0]["duplicate_key_rows"] == 2
    assert duplicate_checks[0]["status"] == "PASSED_WITH_NOTE"
    assert primary_key_checks[0]["status"] == "FAILED"
