# CDEBite dbt Warehouse

This project builds the analytics layer for CDEBite's food-delivery platform. Apache Airflow owns execution of the production workflow: ingestion, Silver validation, Redshift loading, then `dbt build`. Do not provision warehouse infrastructure or trigger production dbt runs from this project directory.

## Model Layers

- `models/staging/`: 12 one-to-one projections over the loaded Silver datasets. Source names and grains are retained; these models avoid business-level joins and aggregation.
- `models/intermediate/`: reusable business logic and safe aggregation. Child grains are summarized before joining to order grain. Commission contracts use the order placement date; app funnel rows are grouped by session; refunds distinguish approved and pending status.
- `models/marts/`: six dimensions, seven facts and six reporting marts. Facts retain their native grains: order, item line, payment attempt, support ticket, shift, app event and GPS ping.

## Sources and Grain Decisions

The 12 source datasets comprise six PostgreSQL tables, four Google Drive trackers and two S3 Parquet datasets. `restuarant_commission_contracts` preserves the upstream spelling.

- Payment rows represent attempts, not orders. Do not sum attempt amounts as order revenue.
- Refund rows represent support tickets. Only `approved` is counted as an approved refund; `pending` is kept separate.
- Commission percentages are percentage points (for example, 25 means 25 percent). Contracts are matched to orders by restaurant and inclusive effective date.
- Courier shift cost is elapsed shift hours multiplied by the hourly rate. `peak_bonus_per_order` remains a rate because the qualifying-order allocation is not specified.
- App funnel stages are event-presence flags grouped to one row per non-null session. Campaign attribution is descriptive, not causal.
- GPS remains at ping grain. Silver deduplicates `ping_id` by earliest `received_at`; this dbt project does not deduplicate it again.
- Current-state customer, restaurant and courier dimensions are not Type 2 history.
- The order contribution-style output is explicitly an estimate: delivery fee plus estimated commission less approved support refunds. It excludes discount allocation, courier costs, taxes, overhead and other expenses, and must not be presented as full company profit.

## Tests and Documentation

Model descriptions, grains, important columns and column tests are defined in schema YAML beside the model layers. Singular SQL tests cover order-total and item-subtotal reconciliation, payment-attempt sequencing, lifecycle timestamp order, effective commission matching, contract overlap, GPS coordinate bounds, and aggregate mart grain uniqueness.

## Validation and Execution

Safe local checks that do not connect to Redshift:

```powershell
# From the repository root
.\.venv\Scripts\dbt.exe parse --project-dir transformations\cdebite --profiles-dir "$HOME\.dbt"
.\.venv\Scripts\dbt.exe ls --resource-type model --project-dir transformations\cdebite --profiles-dir "$HOME\.dbt"
```

Production execution is initiated by the Airflow DAG after Silver publication and Redshift loading succeed. Airflow's `dbt build` runs the selected project's models and tests. Do not run `dbt run`, `dbt test`, `dbt build`, Terraform apply, or warehouse DDL manually as part of this dbt project workflow.

A successful `dbt parse` validates project/YAML/Jinja graph structure; it does not prove Redshift SQL execution. Redshift execution and all data tests remain to be verified by the Airflow-managed run.
