
-- CDEBite Redshift warehouse setup
-- Source: validated Silver Parquet datasets in S3
-- Timestamps are stored as UTC values in Redshift TIMESTAMP columns.

CREATE SCHEMA IF NOT EXISTS "raw";
CREATE SCHEMA IF NOT EXISTS "analytics";

-- =========================================================
-- POSTGRESQL DATASETS
-- =========================================================

CREATE TABLE IF NOT EXISTS "raw"."users" (
    user_id VARCHAR(65535),
    full_name VARCHAR(65535),
    email VARCHAR(65535),
    phone_number VARCHAR(65535),
    city VARCHAR(65535),
    signup_at TIMESTAMP,
    account_status VARCHAR(65535),
    updated_at TIMESTAMP,
    source_extracted_at TIMESTAMP,
    load_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "raw"."restaurants" (
    restaurant_id VARCHAR(65535),
    restaurant_name VARCHAR(65535),
    cuisine_type VARCHAR(65535),
    city VARCHAR(65535),
    street_address VARCHAR(65535),
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    avg_prep_time_mins BIGINT,
    is_active BOOLEAN,
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    source_extracted_at TIMESTAMP,
    load_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "raw"."couriers" (
    courier_id VARCHAR(65535),
    full_name VARCHAR(65535),
    phone_number VARCHAR(65535),
    city VARCHAR(65535),
    vehicle_type VARCHAR(65535),
    created_at TIMESTAMP,
    source_extracted_at TIMESTAMP,
    load_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "raw"."orders" (
    order_id VARCHAR(65535),
    user_id VARCHAR(65535),
    restaurant_id VARCHAR(65535),
    delivery_latitude DOUBLE PRECISION,
    delivery_longitude DOUBLE PRECISION,
    courier_id VARCHAR(65535),
    promo_code VARCHAR(65535),
    order_status VARCHAR(65535),
    subtotal_amount DOUBLE PRECISION,
    delivery_fee DOUBLE PRECISION,
    discount_amount DOUBLE PRECISION,
    total_amount DOUBLE PRECISION,
    placed_at TIMESTAMP,
    preparing_at TIMESTAMP,
    picked_up_at TIMESTAMP,
    delivered_at TIMESTAMP,
    cancelled_at TIMESTAMP,
    updated_at TIMESTAMP,
    source_extracted_at TIMESTAMP,
    load_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "raw"."order_items" (
    order_item_id VARCHAR(65535),
    order_id VARCHAR(65535),
    item_name VARCHAR(65535),
    item_category VARCHAR(65535),
    quantity BIGINT,
    unit_price DOUBLE PRECISION,
    line_total DOUBLE PRECISION,
    created_at TIMESTAMP,
    source_extracted_at TIMESTAMP,
    load_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "raw"."payments" (
    payment_id VARCHAR(65535),
    order_id VARCHAR(65535),
    payment_method VARCHAR(65535),
    payment_status VARCHAR(65535),
    amount DOUBLE PRECISION,
    currency VARCHAR(65535),
    provider_txn_ref VARCHAR(65535),
    attempt_number BIGINT,
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    source_extracted_at TIMESTAMP,
    load_time TIMESTAMP
);

-- =========================================================
-- GOOGLE DRIVE DATASETS
-- =========================================================

CREATE TABLE IF NOT EXISTS "raw"."restuarant_commission_contracts" (
    contract_id VARCHAR(65535),
    restaurant_id VARCHAR(65535),
    restaurant_name VARCHAR(65535),
    commission_pct DOUBLE PRECISION,
    onboarding_fee DOUBLE PRECISION,
    effective_from TIMESTAMP,
    effective_to TIMESTAMP,
    load_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "raw"."courier_shifts_incentives" (
    shift_id VARCHAR(65535),
    courier_id VARCHAR(65535),
    city VARCHAR(65535),
    vehicle_type VARCHAR(65535),
    shift_start_ts TIMESTAMP,
    shift_end_ts TIMESTAMP,
    base_hourly_rate DOUBLE PRECISION,
    peak_bonus_per_order DOUBLE PRECISION,
    load_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "raw"."support_refunds_disputes" (
    ticket_id VARCHAR(65535),
    order_id VARCHAR(65535),
    reason VARCHAR(65535),
    refund_amount DOUBLE PRECISION,
    status VARCHAR(65535),
    created_at TIMESTAMP,
    load_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "raw"."marketing_campaigns_promos" (
    campaign_promo_id VARCHAR(65535),
    campaign_name VARCHAR(65535),
    promo_code VARCHAR(65535),
    discount_type VARCHAR(65535),
    discount_value DOUBLE PRECISION,
    min_order_subtotal DOUBLE PRECISION,
    start_date TIMESTAMP,
    end_date TIMESTAMP,
    target_city VARCHAR(65535),
    load_time TIMESTAMP
);

-- =========================================================
-- SOURCE S3 DATASETS
-- =========================================================

CREATE TABLE IF NOT EXISTS "raw"."app_events" (
    event_id VARCHAR(65535),
    session_id VARCHAR(65535),
    user_id VARCHAR(65535),
    order_id VARCHAR(65535),
    restaurant_id VARCHAR(65535),
    event_name VARCHAR(65535),
    event_timestamp TIMESTAMP,
    ingested_at TIMESTAMP,
    promo_code VARCHAR(65535),
    device_platform VARCHAR(65535),
    app_version VARCHAR(65535),
    city VARCHAR(65535),
    event_properties VARCHAR(65535),
    load_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS "raw"."driver_gps_pings" (
    ping_id VARCHAR(65535),
    courier_id VARCHAR(65535),
    order_id VARCHAR(65535),
    ping_timestamp TIMESTAMP,
    received_at TIMESTAMP,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    speed_kmh DOUBLE PRECISION,
    heading_deg DOUBLE PRECISION,
    accuracy_m DOUBLE PRECISION,
    courier_status VARCHAR(65535),
    battery_pct BIGINT,
    load_time TIMESTAMP
);
