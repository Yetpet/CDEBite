# CDEBite — Data Dictionary

## 1. Purpose

This document describes the source datasets integrated into the CDEBite data engineering platform and their representation in the Redshift raw schema.

It provides:
- Source system and dataset descriptions.
- Dataset grain.
- Candidate business identifiers.
- Field names and warehouse data types.
- Relationships between operational datasets.
- Mapping to downstream analytical models.

The dictionary is based on the configured dbt source definitions and the Redshift raw schema inventory.

## 2. Source System Overview

CDEBite integrates 12 datasets from three source groups.

| Source group | Source system | Number of datasets | Warehouse schema |
|---|---|---:|---|
| `raw_postgres` | PostgreSQL | 6 | `raw` |
| `raw_google_drive` | Google Drive/Sheets | 4 | `raw` |
| `raw_s3` | Amazon S3 Parquet | 2 | `raw` |
| **Total** | **3 source groups** | **12** | **raw** |

## 3. Dataset Inventory

| Dataset | Source group | Grain | Candidate identifier |
|---|---|---|---|
| `users` | PostgreSQL | One record per customer | `user_id` |
| `restaurants` | PostgreSQL | One record per restaurant | `restaurant_id` |
| `couriers` | PostgreSQL | One record per courier | `courier_id` |
| `orders` | PostgreSQL | One record per order | `order_id` |
| `order_items` | PostgreSQL | One record per order line item | `order_item_id` |
| `payments` | PostgreSQL | One record per payment attempt | `payment_id` |
| `restuarant_commission_contracts` | Google Drive/Sheets | One record per commission contract | `contract_id` |
| `courier_shifts_incentives` | Google Drive/Sheets | One record per courier shift | `shift_id` |
| `support_refunds_disputes` | Google Drive/Sheets | One record per support ticket | `ticket_id` |
| `marketing_campaigns_promos` | Google Drive/Sheets | One record per campaign/promo definition | `campaign_promo_id` |
| `app_events` | Amazon S3 Parquet | One record per application event | `event_id` |
| `driver_gps_pings` | Amazon S3 Parquet | One record per courier GPS ping | `ping_id` |

Candidate identifiers are inferred from the source field names and data model. They should not be interpreted as a declaration of enforced primary-key constraints.

## 4. PostgreSQL Datasets

Source group: `raw_postgres`

Warehouse schema: `raw`

### 4.1 users

**Description:** Customer profiles, contact attributes, signup time and current account status.

**Grain:** One record per customer.

**Candidate identifier:** `user_id`

| Column | Data type | Description |
|---|---|---|
| `user_id` | VARCHAR | Customer identifier |
| `full_name` | VARCHAR | Customer full name |
| `email` | VARCHAR | Customer email address |
| `phone_number` | VARCHAR | Customer phone number |
| `city` | VARCHAR | Customer city |
| `signup_at` | TIMESTAMP | Customer registration timestamp |
| `account_status` | VARCHAR | Current customer account status |
| `updated_at` | TIMESTAMP | Last recorded update timestamp |
| `source_extracted_at` | TIMESTAMP | Source extraction timestamp |

### 4.2 restaurants

**Description:** Restaurant profile, location, cuisine and preparation-time attributes.

**Grain:** One record per restaurant.

**Candidate identifier:** `restaurant_id`

| Column | Data type | Description |
|---|---|---|
| `restaurant_id` | VARCHAR | Restaurant identifier |
| `restaurant_name` | VARCHAR | Restaurant name |
| `cuisine_type` | VARCHAR | Restaurant cuisine classification |
| `city` | VARCHAR | Restaurant city |
| `street_address` | VARCHAR | Restaurant street address |
| `latitude` | DOUBLE PRECISION | Restaurant latitude |
| `longitude` | DOUBLE PRECISION | Restaurant longitude |
| `avg_prep_time_mins` | BIGINT | Average food preparation time in minutes |
| `is_active` | BOOLEAN | Indicates whether the restaurant is active |
| `created_at` | TIMESTAMP | Restaurant creation timestamp |
| `updated_at` | TIMESTAMP | Last recorded update timestamp |
| `source_extracted_at` | TIMESTAMP | Source extraction timestamp |

### 4.3 couriers

**Description:** Current courier profile and vehicle attributes.

**Grain:** One record per courier.

**Candidate identifier:** `courier_id`

| Column | Data type | Description |
|---|---|---|
| `courier_id` | VARCHAR | Courier identifier |
| `full_name` | VARCHAR | Courier full name |
| `phone_number` | VARCHAR | Courier phone number |
| `city` | VARCHAR | Courier city |
| `vehicle_type` | VARCHAR | Courier vehicle type |
| `created_at` | TIMESTAMP | Courier record creation timestamp |
| `source_extracted_at` | TIMESTAMP | Source extraction timestamp |

### 4.4 orders

**Description:** Order-level transactions, amounts, assignments, statuses and lifecycle timestamps.

**Grain:** One record per order.

**Candidate identifier:** `order_id`

| Column | Data type | Description |
|---|---|---|
| `order_id` | VARCHAR | Order identifier |
| `user_id` | VARCHAR | Customer associated with the order |
| `restaurant_id` | VARCHAR | Restaurant associated with the order |
| `delivery_latitude` | DOUBLE PRECISION | Delivery location latitude |
| `delivery_longitude` | DOUBLE PRECISION | Delivery location longitude |
| `courier_id` | VARCHAR | Assigned courier identifier |
| `promo_code` | VARCHAR | Applied promotional code |
| `order_status` | VARCHAR | Current or recorded order status |
| `subtotal_amount` | DOUBLE PRECISION | Order subtotal before additional charges and discounts |
| `delivery_fee` | DOUBLE PRECISION | Delivery fee |
| `discount_amount` | DOUBLE PRECISION | Discount applied to the order |
| `total_amount` | DOUBLE PRECISION | Recorded total order amount |
| `placed_at` | TIMESTAMP | Order placement timestamp |
| `preparing_at` | TIMESTAMP | Food preparation start timestamp |
| `picked_up_at` | TIMESTAMP | Courier pickup timestamp |
| `delivered_at` | TIMESTAMP | Delivery completion timestamp |
| `cancelled_at` | TIMESTAMP | Order cancellation timestamp |
| `updated_at` | TIMESTAMP | Last recorded order update |
| `source_extracted_at` | TIMESTAMP | Source extraction timestamp |

### 4.5 order_items

**Description:** Item-line records associated with orders. Multiple records per order are expected.

**Grain:** One record per order line item.

**Candidate identifier:** `order_item_id`

| Column | Data type | Description |
|---|---|---|
| `order_item_id` | VARCHAR | Order item identifier |
| `order_id` | VARCHAR | Parent order identifier |
| `item_name` | VARCHAR | Name of the ordered item |
| `item_category` | VARCHAR | Item category |
| `quantity` | BIGINT | Quantity ordered |
| `unit_price` | DOUBLE PRECISION | Price per unit |
| `line_total` | DOUBLE PRECISION | Total amount for the item line |
| `created_at` | TIMESTAMP | Item record creation timestamp |
| `source_extracted_at` | TIMESTAMP | Source extraction timestamp |

### 4.6 payments

**Description:** Individual payment attempts associated with orders. Payment retries create multiple records per order.

**Grain:** One record per payment attempt.

**Candidate identifier:** `payment_id`

| Column | Data type | Description |
|---|---|---|
| `payment_id` | VARCHAR | Payment attempt identifier |
| `order_id` | VARCHAR | Associated order identifier |
| `payment_method` | VARCHAR | Payment method |
| `payment_status` | VARCHAR | Payment attempt status |
| `amount` | DOUBLE PRECISION | Payment amount |
| `currency` | VARCHAR | Payment currency |
| `provider_txn_ref` | VARCHAR | Payment provider transaction reference |
| `attempt_number` | BIGINT | Payment attempt sequence number |
| `created_at` | TIMESTAMP | Payment attempt creation timestamp |
| `updated_at` | TIMESTAMP | Last recorded payment update |
| `source_extracted_at` | TIMESTAMP | Source extraction timestamp |

## 5. Google Drive/Sheets Datasets

Source group: `raw_google_drive`

Warehouse schema: `raw`

### 5.1 restuarant_commission_contracts

**Description:** Restaurant commission terms with effective date ranges. The original source spelling is retained in the warehouse.

**Grain:** One record per commission contract.

**Candidate identifier:** `contract_id`

| Column | Data type | Description |
|---|---|---|
| `contract_id` | VARCHAR | Commission contract identifier |
| `restaurant_id` | VARCHAR | Associated restaurant identifier |
| `restaurant_name` | VARCHAR | Restaurant name |
| `commission_pct` | DOUBLE PRECISION | Contractual commission percentage |
| `onboarding_fee` | DOUBLE PRECISION | Restaurant onboarding fee |
| `effective_from` | TIMESTAMP | Contract effective start timestamp |
| `effective_to` | TIMESTAMP | Contract effective end timestamp |

### 5.2 courier_shifts_incentives

**Description:** Courier shift start/end times, base hourly rate and per-order peak bonus rate.

**Grain:** One record per courier shift.

**Candidate identifier:** `shift_id`

| Column | Data type | Description |
|---|---|---|
| `shift_id` | VARCHAR | Courier shift identifier |
| `courier_id` | VARCHAR | Associated courier identifier |
| `city` | VARCHAR | City in which the shift takes place |
| `vehicle_type` | VARCHAR | Courier vehicle type |
| `shift_start_ts` | TIMESTAMP | Shift start timestamp |
| `shift_end_ts` | TIMESTAMP | Shift end timestamp |
| `base_hourly_rate` | DOUBLE PRECISION | Base hourly courier rate |
| `peak_bonus_per_order` | DOUBLE PRECISION | Additional bonus per eligible order |

### 5.3 support_refunds_disputes

**Description:** Support tickets and refund amounts. Records support tickets, refund amounts and their associated status.

**Grain:** One record per support ticket.

**Candidate identifier:** `ticket_id`

| Column | Data type | Description |
|---|---|---|
| `ticket_id` | VARCHAR | Support ticket identifier |
| `order_id` | VARCHAR | Associated order identifier |
| `reason` | VARCHAR | Support ticket or dispute reason |
| `refund_amount` | DOUBLE PRECISION | Recorded refund amount |
| `status` | VARCHAR | Support ticket or refund status |
| `created_at` | TIMESTAMP | Ticket creation timestamp |

### 5.4 marketing_campaigns_promos

**Description:** Campaign promo codes, discount rules, dates and target city.

**Grain:** One record per campaign/promo definition.

**Candidate identifier:** `campaign_promo_id`

| Column | Data type | Description |
|---|---|---|
| `campaign_promo_id` | VARCHAR | Campaign/promo identifier |
| `campaign_name` | VARCHAR | Marketing campaign name |
| `promo_code` | VARCHAR | Promotional code |
| `discount_type` | VARCHAR | Type of discount |
| `discount_value` | DOUBLE PRECISION | Configured discount value |
| `min_order_subtotal` | DOUBLE PRECISION | Minimum order subtotal for eligibility |
| `start_date` | TIMESTAMP | Campaign start timestamp |
| `end_date` | TIMESTAMP | Campaign end timestamp |
| `target_city` | VARCHAR | Campaign target city |

## 6. Amazon S3 Parquet Datasets

Source group: `raw_s3`

Warehouse schema: `raw`

### 6.1 app_events

**Description:** Application journey events. Order and restaurant identifiers can be null for early funnel events.

**Grain:** One record per application event.

**Candidate identifier:** `event_id`

| Column | Data type | Description |
|---|---|---|
| `event_id` | VARCHAR | Application event identifier |
| `session_id` | VARCHAR | User application session identifier |
| `user_id` | VARCHAR | Associated customer identifier |
| `order_id` | VARCHAR | Associated order identifier; may be null |
| `restaurant_id` | VARCHAR | Associated restaurant identifier; may be null |
| `event_name` | VARCHAR | Name of the application event |
| `event_timestamp` | TIMESTAMP | Time the event occurred |
| `ingested_at` | TIMESTAMP | Time the event was ingested |
| `promo_code` | VARCHAR | Promotional code associated with the event |
| `device_platform` | VARCHAR | Device platform |
| `app_version` | VARCHAR | Application version |
| `city` | VARCHAR | Associated city |
| `event_properties` | VARCHAR | Event-specific properties |

### 6.2 driver_gps_pings

**Description:** Courier GPS telemetry at ping grain. Duplicate ping IDs are deduplicated in Silver.

**Grain:** One record per GPS ping.

**Candidate identifier:** `ping_id`

| Column | Data type | Description |
|---|---|---|
| `ping_id` | VARCHAR | GPS ping identifier |
| `courier_id` | VARCHAR | Associated courier identifier |
| `order_id` | VARCHAR | Associated order identifier |
| `ping_timestamp` | TIMESTAMP | Time the GPS ping was recorded |
| `received_at` | TIMESTAMP | Time the ping was received |
| `latitude` | DOUBLE PRECISION | Courier latitude |
| `longitude` | DOUBLE PRECISION | Courier longitude |
| `speed_kmh` | DOUBLE PRECISION | Courier speed in kilometres per hour |
| `heading_deg` | DOUBLE PRECISION | Direction of travel in degrees |
| `accuracy_m` | DOUBLE PRECISION | GPS location accuracy in metres |
| `courier_status` | VARCHAR | Courier operational status |
| `battery_pct` | BIGINT | Courier device battery percentage |

## 7. Data Relationships

The following relationships describe the principal business identifiers connecting the operational datasets.

| Parent dataset | Parent identifier | Related dataset | Related identifier |
|---|---|---|---|
| `users` | `user_id` | `orders` | `user_id` |
| `restaurants` | `restaurant_id` | `orders` | `restaurant_id` |
| `couriers` | `courier_id` | `orders` | `courier_id` |
| `orders` | `order_id` | `order_items` | `order_id` |
| `orders` | `order_id` | `payments` | `order_id` |
| `orders` | `order_id` | `support_refunds_disputes` | `order_id` |
| `restaurants` | `restaurant_id` | `restuarant_commission_contracts` | `restaurant_id` |
| `couriers` | `courier_id` | `courier_shifts_incentives` | `courier_id` |
| `couriers` | `courier_id` | `driver_gps_pings` | `courier_id` |
| `orders` | `order_id` | `driver_gps_pings` | `order_id` |
| `users` | `user_id` | `app_events` | `user_id` |
| `orders` | `order_id` | `app_events` | `order_id` |
| `restaurants` | `restaurant_id` | `app_events` | `restaurant_id` |

These relationships represent the logical business model. They should not be interpreted as proof that every relationship is enforced by a physical foreign-key constraint.

## 8. Data Types and Conventions

The Redshift schema uses the following principal data types:

| Redshift data type | Typical usage |
|---|---|
| VARCHAR | Identifiers, names, statuses and categorical attributes |
| BIGINT | Integer quantities and counters |
| DOUBLE PRECISION | Monetary, percentage, coordinate and measurement values |
| BOOLEAN | True/false indicators |
| TIMESTAMP WITHOUT TIME ZONE | Event, operational and lifecycle timestamps |

### Timestamp convention

Operational and event timestamps are represented as `TIMESTAMP WITHOUT TIME ZONE` in the inspected raw schema.

The Silver processing contract enforces microsecond timestamp precision.

### Load metadata

The warehouse loading process adds a `load_time` timestamp to the raw tables. The dbt analytical table models also expose `load_time`.

This is warehouse-generated processing metadata rather than a source-system business attribute.

## 9. Analytical Model Mapping

The source datasets feed the dbt staging, intermediate and mart layers.

The analytical project contains the following principal table models:

| Analytical model | Business subject |
|---|---|
| `dim_customers` | Customer dimension |
| `dim_restaurants` | Restaurant dimension |
| `dim_couriers` | Courier dimension |
| `dim_campaigns` | Marketing campaign dimension |
| `dim_restaurant_commission_contracts` | Commission contract dimension |
| `dim_date` | Date dimension |
| `fct_orders` | Order facts |
| `fct_order_items` | Order item facts |
| `fct_payment_attempts` | Payment attempt facts |
| `fct_refunds` | Refund facts |
| `fct_courier_shifts` | Courier shift facts |
| `fct_driver_gps_pings` | GPS telemetry facts |
| `fct_app_events` | Application event facts |
| `mart_order_performance` | Order performance analytics |
| `mart_order_profitability` | Order profitability analytics |
| `mart_courier_performance` | Courier performance analytics |
| `mart_restaurant_performance` | Restaurant performance analytics |
| `mart_payment_performance` | Payment performance analytics |
| `mart_marketing_funnel` | Marketing funnel analytics |

The project also contains intermediate transformation models and staging views.

## 10. Inventory Summary

| Source group | Datasets | Columns |
|---|---:|---:|
| PostgreSQL | 6 | 67 |
| Google Drive/Sheets | 4 | 30 |
| Amazon S3 Parquet | 2 | 25 |
| **Total** | **12** | **122** |

The column counts above represent the inspected source schema export. The warehouse-generated `load_time` metadata is additional to the 122 source columns.

## 11. Notes and Limitations

- Candidate identifiers are inferred from the dataset structure and naming conventions.
- Exact nullability and uniqueness constraints are not specified in this inventory.
- Field descriptions are based on source definitions and field names; detailed business semantics should be confirmed against source-system documentation where available.
- The source spelling `restuarant_commission_contracts` is intentionally preserved for compatibility with the existing warehouse and dbt project.
- The data dictionary describes the raw source datasets and their principal analytical relationships. It does not replace the individual dbt model documentation.