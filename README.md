# Source-to-Pay Control Tower

A production-ready, templatized Source-to-Pay (S2P) Control Tower demo built as a Databricks Asset Bundle. Deploy a complete finance operations solution to any Databricks workspace with a single command.

## Target Audience

- **Solution Architects** demonstrating Databricks Data Intelligence Platform capabilities
- **Field Engineers** running customer POCs and workshops
- **Procurement & Finance teams** evaluating modern S2P analytics solutions
- **Data Engineers** learning DABs, Lakeflow, and Lakebase patterns

## Overview

This project showcases a complete S2P finance operations solution integrating:

- **Dash Web Application** - Interactive UI for spend analytics, supplier management, and operations
- **Lakeflow Pipeline** - Medallion architecture ETL (bronze → silver → gold)
- **Lakebase PostgreSQL** - Operational database for approvals, audits, and exceptions
- **Model Serving** - ML-based supplier risk scoring with real-time inference
- **Genie Space** - Natural language analytics for ad-hoc queries
- **AI/BI Dashboard** - Embedded spend analytics and visualizations
- **Document Intelligence** - AI-powered PDF parsing for compliance documents

## Application Tabs

### 1. Home Dashboard
Executive summary with real-time KPIs, quick action buttons, and an interactive architecture diagram showing all Databricks resources powering the solution.

### 2. Spend Analytics
Embedded AI/BI dashboard showing spend breakdowns by category, region, and supplier. Drill-down capabilities for detailed analysis with filter controls.

### 3. Supplier Risk Scoring
ML-powered risk assessment using the Model Serving endpoint. Features:
- Real-time risk predictions with risk tier (Low/Medium/High)
- What-if scenario analysis to simulate metric changes
- Human-in-the-loop risk overrides stored in Lakebase

### 4. Payment Approvals
Operational workflow for payment processing powered by Lakebase PostgreSQL:
- Prioritized approval queue with urgency indicators
- Bulk approve/reject with audit trail
- Early payment discount tracking

### 5. Invoice Matching
3-way match analysis (PO → Goods Receipt → Invoice):
- Variance detection with tolerance thresholds
- Exception resolution workflow
- Match status visualization

### 6. Compliance Intelligence
Document-powered compliance tracking:
- Upload supplier compliance PDFs (ISO certs, audit reports)
- AI parsing using `ai_parse_document()` and Claude
- Expiration tracking and certification status

## Quick Start

### Prerequisites

- Databricks workspace with:
  - Unity Catalog enabled
  - Lakebase feature enabled
  - Model Serving enabled
- Databricks CLI configured
- Python 3.10+

### Deployment

```bash
# 1. Clone and configure
cd s2pDABS

# 2. Edit databricks.yml - set your workspace host for the target
#    Update targets.prod.host with your workspace URL

# 3. Validate the bundle
databricks bundle validate --target dev

# 4. Deploy the bundle (creates app, pipeline, job)
databricks bundle deploy --target dev

# 5. Run initialization - this creates everything!
databricks bundle run init_s2p_data --target dev
```

The init job will:
- Create Unity Catalog schemas and volumes
- Generate synthetic S2P data
- Run the Lakeflow pipeline
- Create compliance table with sample data
- Register ML model to Unity Catalog
- Set up Lakebase PostgreSQL
- Grant all permissions to app service principal

### Post-Deployment (Optional)

```bash
# Create Genie Space for natural language analytics
python scripts/setup_genie.py --catalog <catalog> --warehouse-id <warehouse_id>

# Update genie_space_id in databricks.yml and redeploy
databricks bundle deploy --target dev
```

## Project Structure

```
s2pDABS/
├── databricks.yml              # DAB configuration with variables
├── README.md                   # This file
├── DEPLOYMENT.md               # Detailed deployment guide
├── TROUBLESHOOTING.md          # Common issues and fixes
├── app/                        # Dash web application
│   ├── app.py                  # Main application
│   ├── app.yaml                # App resource config
│   ├── config.py               # Environment configuration
│   ├── requirements.txt        # Python dependencies
│   ├── s2p_pipeline.sql        # Lakeflow pipeline SQL
│   ├── assets/custom.css       # Styling
│   └── src/services/           # Lakebase & document clients
├── data/                       # Sample data files
│   ├── suppliers/
│   ├── contracts/
│   ├── purchase_orders/
│   ├── goods_receipts/
│   ├── invoices/
│   └── payments/
├── models/                     # ML model code
│   └── supplier_risk_model.py
├── notebooks/                  # Setup and initialization notebooks
│   ├── 01_create_schemas.py
│   ├── 02_generate_synthetic_data.py
│   ├── 02a_upload_sample_data.py
│   ├── 03_register_ml_model.py
│   ├── 04_setup_compliance.py
│   ├── 05_setup_lakebase.py
│   └── 07_setup_permissions.py
├── resources/                  # DAB resource definitions
│   ├── app.yml
│   ├── pipeline.yml
│   └── jobs/init_data.yml
├── scripts/                    # Utility scripts
│   └── setup_genie.py
└── sql/                        # SQL scripts
    ├── create_compliance_table.sql
    └── parse_compliance_documents.sql
```

## Configuration

### Bundle Variables

Key variables in `databricks.yml`:

| Variable | Description |
|----------|-------------|
| `catalog` | Unity Catalog name |
| `bronze_schema` | Bronze layer schema (default: s2p_bronze) |
| `silver_schema` | Silver layer schema (default: s2p_silver) |
| `gold_schema` | Gold layer schema (default: s2p_gold) |
| `operational_schema` | Operational schema (default: s2p_operational) |
| `warehouse_id` | SQL Warehouse ID |
| `pipeline_id` | Lakeflow Pipeline ID (set after first deploy) |
| `genie_space_id` | Genie Space ID (optional) |
| `lakebase_project_name` | Lakebase project name |
| `lakebase_endpoint` | Lakebase PostgreSQL endpoint |
| `app_name` | Databricks App name |

### Environment Variables

The app uses these environment variables (set via app.yaml):

| Variable | Description |
|----------|-------------|
| `S2P_CATALOG` | Unity Catalog name |
| `S2P_WAREHOUSE_ID` | SQL Warehouse ID |
| `S2P_DASHBOARD_ID` | Dashboard ID for embedding |
| `GENIE_SPACE_ID` | Genie Space ID |
| And more... | See app/app.yaml |

## Data Model

### S2P Entities

- **Suppliers** (50) - Master data with performance metrics
- **Contracts** (100) - Supplier agreements
- **Purchase Orders** (5,000) - Procurement transactions
- **Goods Receipts** (~4,500) - Receiving records
- **Invoices** (10,000) - Supplier invoices
- **Payments** (~3,400) - Payment records

### Pipeline Tables

| Layer | Tables |
|-------|--------|
| Bronze | bronze_suppliers, bronze_contracts, bronze_purchase_orders, bronze_goods_receipts, bronze_invoices, bronze_payments |
| Silver | silver_suppliers, silver_contracts, silver_purchase_orders, silver_goods_receipts, silver_invoices, silver_payments |
| Gold | gold_spend_summary, gold_supplier_performance, gold_three_way_match, gold_payment_aging, gold_supplier_risk_factors |

### Lakebase Tables

- `pending_approvals` - Payment approval queue
- `risk_overrides` - Human-in-the-loop risk adjustments
- `audit_log` - Complete audit trail
- `match_exceptions` - Invoice/PO matching exceptions

## Troubleshooting

See [TROUBLESHOOTING.md](TROUBLESHOOTING.md) for common issues and solutions.

## License

Internal use only - Databricks Field Engineering
