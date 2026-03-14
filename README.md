# MerQube Market Data Quality Guardrails

**Production-grade data quality validation pipeline for financial market data processing**

---

## Overview

This POC demonstrates end-to-end AWS-native data engineering patterns for market data quality validation, normalization, and governance at scale. Built to support MerQube-style index computation and rules-based investing workflows with audit-ready lineage and stakeholder-facing data catalogs.

**Key Features:**
- AWS Glue ETL jobs for large-scale market data ingestion and normalization
- Airflow DAG orchestration for scheduled quality checks and alerting workflows
- PySpark transformations for financial identifier standardization (ISIN, SEDOL, CUSIP)
- Dimensional modeling (fact/dimension tables) with SCD Type 2 historical versioning
- S3 data lake storage with Athena query access and Redshift warehouse integration
- Terraform IaC for reproducible cloud infrastructure deployment
- Docker containerization for consistent local development and testing

---

## Architecture

```
Market Data Sources
      ↓
AWS S3 (raw zone)
      ↓
Glue ETL Jobs (PySpark transformations)
      ↓
S3 (normalized zone) + Athena/Redshift
      ↓
Airflow DAG (orchestration + quality checks)
      ↓
Alerts + Data Catalog + Audit Logs
```

---

## Tech Stack

- **Cloud Platform:** AWS (S3, Glue, Lambda, Athena, Redshift)
- **Orchestration:** Apache Airflow
- **Transformations:** PySpark (Glue jobs)
- **Infrastructure:** Terraform
- **Containerization:** Docker
- **Languages:** Python 3.11+, SQL

---

## Project Structure

```
merqube-market-data-guardrails/
├── README.md
├── docker-compose.yml                # Local Airflow + dev environment
├── Dockerfile
├── requirements.txt
├── terraform/                        # IaC for AWS resources
│   ├── main.tf
│   ├── glue.tf                       # Glue jobs, crawlers, catalog
│   ├── s3.tf                         # Data lake buckets
│   ├── athena.tf                     # Athena workgroups
│   └── variables.tf
├── glue_jobs/                        # PySpark ETL scripts
│   ├── normalize_market_data.py      # Identifier standardization
│   ├── corporate_actions_etl.py      # Corporate action event processing
│   └── dimensional_model.py          # Fact/dimension table builds
├── airflow_dags/                     # Orchestration workflows
│   ├── market_data_quality_dag.py    # Quality validation + alerting
│   └── etl_orchestration_dag.py      # End-to-end ETL pipeline
├── sql/                              # Athena/Redshift queries
│   ├── create_fact_tables.sql
│   ├── create_dimension_tables.sql
│   └── quality_checks.sql
└── tests/                            # Unit + integration tests
    ├── test_normalize_identifiers.py
    ├── test_dimensional_model.py
    └── test_quality_checks.py
```

---

## Quick Start

### Prerequisites
- Docker & Docker Compose
- AWS CLI configured with credentials
- Terraform 1.5+

### Local Development
```bash
# Build and start local Airflow + dev environment
docker-compose up -d

# Access Airflow UI
http://localhost:8080

# Run tests
docker exec -it merqube-airflow pytest tests/
```

### AWS Deployment
```bash
cd terraform/
terraform init
terraform plan
terraform apply

# Deploy Glue jobs
aws glue create-job --cli-input-json file://glue_jobs/config.json
```

---

## Key Components

### 1. Glue ETL Jobs
- **normalize_market_data.py:** Standardizes financial instrument identifiers (ISIN, SEDOL, CUSIP) across data sources
- **corporate_actions_etl.py:** Processes corporate action events (splits, dividends, mergers) with effective dating
- **dimensional_model.py:** Builds fact/dimension tables with SCD Type 2 historical versioning for audit traceability

### 2. Airflow DAGs
- **market_data_quality_dag.py:** Scheduled quality validation checks with automated alerting on threshold breaches
- **etl_orchestration_dag.py:** End-to-end pipeline orchestration (ingestion → normalization → quality → catalog update)

### 3. Data Quality Checks
- Completeness: Missing identifier counts, null value detection
- Consistency: Cross-source identifier reconciliation
- Timeliness: Data freshness SLA monitoring
- Accuracy: Historical snapshot validation against known references

### 4. Dimensional Model
- **Fact Tables:** Daily market data observations (price, volume, calculated metrics)
- **Dimension Tables:** Instruments, corporate actions, data sources, calendar
- **SCD Type 2:** Historical versioning with effective_from/effective_to dates for audit compliance

---

## Testing

```bash
# Unit tests (identifier normalization, data quality rules)
pytest tests/test_normalize_identifiers.py

# Integration tests (full pipeline with sample data)
pytest tests/test_quality_checks.py

# All tests
pytest tests/ -v
```

---

## Monitoring & Observability

- **Airflow UI:** DAG run history, task logs, execution metrics
- **CloudWatch Logs:** Glue job logs, Lambda function logs
- **Athena Queries:** Ad-hoc data quality investigation
- **Data Catalog:** Glue Data Catalog with schema documentation

---

## Production Considerations

- **Security:** IAM roles with least-privilege policies, encryption at rest (S3/Glue), VPC endpoints
- **Scalability:** Auto-scaling Glue DPU allocation, partitioned S3 storage, Redshift WLM
- **Reliability:** Retry logic, dead-letter queues, automated rollback on quality gate failures
- **Cost Optimization:** S3 lifecycle policies, Glue job bookmarks, Athena query result caching

---

## License

MIT License — built as a proof-of-concept demonstration project.

---

## Author

**Venu Gopal Jetti**
Data Engineer | Cloud Data Platforms & Financial Data Pipelines
[LinkedIn](https://www.linkedin.com/in/venu-gopal-jetti-6a412124b/) | [GitHub](https://github.com/venugopaljetti16-lab)
