# E-Commerce Lakehouse on Azure Databricks

Medallion lakehouse built on Azure Databricks and Delta Lake, using the public Olist Brazilian e-commerce dataset (9 tables, ~1.55M rows). Infrastructure is provisioned with Terraform, and a clickstream producer targets Azure Event Hubs through its Kafka-compatible endpoint.

> **Status: work in progress.** Bronze, Silver and SCD Type 2 are implemented. Streaming ingestion, the Gold layer, dbt tests, Unity Catalog governance and Databricks Jobs orchestration are in progress (see [Roadmap](#roadmap)).

## Architecture

```
 Batch CSV files ──► Bronze (raw Delta) ──► Silver (cleansed Delta) ──► Gold (star schema)   [in progress]
 9 Olist tables                              + customers_scd2

 Clickstream producer ──► Azure Event Hubs ──► Structured Streaming ──► silver.clickstream
 (confluent-kafka)        (Kafka protocol)     [in progress]

 Infra: Terraform (Azure)      Compute & storage: Databricks + Delta Lake
```

## Tech stack

Databricks · Delta Lake · PySpark · Azure Event Hubs (Kafka protocol) · Terraform · Python (confluent-kafka) · Structured Streaming *(in progress)* · dbt *(planned)*

## Project status

| Component | Status |
|---|---|
| Azure infrastructure (Terraform) | ✅ Done: resource group, Event Hubs namespace (Standard SKU) and `clickstream` event hub (2 partitions) |
| Bronze batch ingestion | ✅ Done |
| Silver data profiling | ✅ Done (`02_silver_profiling`) |
| Silver transformation | ✅ Done |
| SCD Type 2 on `customers` | ✅ Done: `valid_from` / `valid_to` / `is_current`, updates via Delta `MERGE`, as-of-date queries |
| Clickstream producer → Event Hubs | 🚧 In progress: producer code written; end-to-end send test pending a namespace SKU upgrade |
| Structured Streaming ingestion into Delta | 🚧 In progress |
| Gold layer (star schema) | 🚧 In progress |
| dbt tests | 🚧 In progress |
| Unity Catalog governance (RBAC, PII masking) | 🚧 In progress |
| Databricks Jobs orchestration | 🚧 In progress |

## Data quality findings

Profiling of the raw data surfaced two issues, fixed in the Silver layer:

- **Multi-line CSV parsing on `order_reviews`.** Review comments contain embedded newlines, which shifted columns during parsing. Re-ingesting with `multiLine=True` fixed the misalignment: the table went from 104,162 misaligned rows to 99,224 valid ones. Duplicate `review_id` values are handled with the composite key `(review_id, order_id)`.
- **Out-of-range coordinates in `geolocation`.** 280,243 of 1,000,163 points fall outside Brazil. A bounding-box filter (latitude −33.5 to 5.5, longitude −74 to −34) keeps 719,920 valid points.

Other rules applied in Silver: orders with null delivery dates are kept (they correspond to undelivered statuses), null product categories are mapped to `unknown`, and zero-value payments are preserved.

## SCD Type 2

`customers` history is tracked with `valid_from`, `valid_to` and `is_current`. Changes are applied with a Delta `MERGE`, and the table can be queried as of a given date to retrieve the version of a customer record that was valid at that time (`04_scd2_customers`).

## Repository structure

```
├── infra/terraform/    # Terraform: resource group, Event Hubs namespace, clickstream event hub
├── notebooks/          # 01_bronze_batch, 02_silver_profiling, 03_silver_transform, 04_scd2_customers
├── producer/           # clickstream_producer.py, 01_export_IDs.ipynb, sample_ids.json
├── .env.example        # Required environment variables
├── .gitignore
├── requirements.txt
└── README.md
```

`.env`, `terraform.tfstate` and Terraform secret files are git-ignored and are never committed.

## Getting started

**Prerequisites:** an Azure subscription, Terraform, Python 3.11, and a Databricks workspace with Unity Catalog.

```bash
# 1. Provision infrastructure
cd infra/terraform
terraform init
terraform apply    # Event Hubs namespace uses the Standard SKU, required for the Kafka protocol

# 2. Configure the environment
cp .env.example .env    # then set EVENTHUB_CONNECTION_STRING and EVENTHUB_NAME

# 3. Install dependencies
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 4. Run the notebooks in order (01 → 04) in your Databricks workspace
```

**Dataset:** [Olist Brazilian E-commerce public dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce), 9 CSV files and about 1.55M rows in total. Download the CSVs manually from Kaggle and upload them to the Unity Catalog volume `bronze.raw_olist` before running notebook 01. No data is stored in this repository.

## Clickstream producer

- Sends to Event Hubs through the Kafka-compatible endpoint (`confluent-kafka`, SASL PLAIN with `$ConnectionString` as username). The Standard SKU is required for the Kafka protocol.
- Emits `product_view`, `add_to_cart` and `purchase` events with a 70/20/10 distribution, keyed by `customer_id`.
- 2% of events are deliberately sent late, to test watermark handling in the streaming job.
- Delivery errors are surfaced through `on_delivery` callbacks.
- The end-to-end send test is pending the namespace SKU upgrade.

## Roadmap

- [ ] Structured Streaming ingestion from Event Hubs into Delta (`silver.clickstream`)
- [ ] Gold layer: dimensional model (star schema)
- [ ] dbt models and data tests
- [ ] Unity Catalog governance: RBAC and PII masking
- [ ] Databricks Jobs workflow orchestration
- [ ] Remote Terraform backend instead of local state
- [ ] CI pipeline

## Author

**Hafssa Sajia**, Data Engineering student at INPT, Rabat · [LinkedIn](https://linkedin.com/in/hafssa-sajia)