# S2P Control Tower - Deployment Guide

This guide covers deploying the S2P Control Tower to a new Databricks workspace using Databricks Asset Bundles (DABs).

## Prerequisites

1. **Databricks CLI** installed and configured with target workspace profile
2. **Unity Catalog** enabled in the target workspace
3. **SQL Warehouse** available (Starter Warehouse or Pro)
4. **Lakebase** feature enabled in the workspace
5. **Appropriate permissions** to create apps, pipelines, and Unity Catalog objects

## Quick Start (Fully Automated)

The init job now automates most setup tasks:

```bash
cd /Users/amir.lyall/s2pDABS

# 1. Validate configuration
databricks bundle validate --target dev

# 2. Deploy resources (pipeline, app, job)
databricks bundle deploy --target dev

# 3. Run initialization - THIS DOES EVERYTHING!
databricks bundle run init_s2p_data --target dev
```

**What the init job does automatically:**
- Creates Unity Catalog schemas and volumes
- Generates synthetic S2P data (50 suppliers, 5K POs, 10K invoices, etc.)
- Runs the Lakeflow pipeline (bronze → silver → gold)
- Creates compliance table with sample data
- Registers ML model to Unity Catalog
- Sets up Lakebase PostgreSQL schema and tables
- Grants all permissions to app service principal

## Quick Start (Existing Workspace)

If deploying to the development workspace (fevm-lyall-stable):

```bash
cd /Users/amir.lyall/s2pDABS
databricks bundle validate --target dev
databricks bundle deploy --target dev
databricks bundle run init_s2p_data --target dev
```

## New Workspace Deployment

### Step 1: Configure Target Variables

Edit `databricks.yml` and add a new target or update the `prod` target:

```yaml
targets:
  prod:
    mode: production
    workspace:
      host: https://your-workspace.cloud.databricks.com
    variables:
      catalog: your_catalog_name
      warehouse_id: your_warehouse_id
      # Other variables - see below for how to obtain these
```

### Step 2: Validate and Deploy Bundle

```bash
# Validate configuration
databricks bundle validate --target prod

# Deploy resources (pipeline, app, job)
databricks bundle deploy --target prod
```

### Step 3: Initialize Data

Run the initialization job to create schemas and generate data:

```bash
databricks bundle run init_s2p_data --target prod
```

---

## Post-Deploy Manual Steps

Some resources cannot be created via DABs and require manual setup.

### 1. Lakebase PostgreSQL Setup

Lakebase (Autoscale PostgreSQL) cannot be created via DABs.

#### Create Project

```bash
# Using Databricks CLI
databricks postgres create-project \
  --profile your-profile \
  --json '{
    "project_id": "s2p-operations-db",
    "spec": {
      "display_name": "S2P Operations",
      "pg_version": "17"
    }
  }'
```

Or via the UI: Workspace > Data > Lakebase > Create Project

#### Create Schema and Tables

Connect to Lakebase and run:

```sql
-- Create schema
CREATE SCHEMA IF NOT EXISTS s2p_operations;

-- Pending approvals table
CREATE TABLE s2p_operations.pending_approvals (
    approval_id SERIAL PRIMARY KEY,
    invoice_id VARCHAR(50),
    supplier_id VARCHAR(50),
    supplier_name VARCHAR(200),
    amount DECIMAL(15, 2),
    due_date DATE,
    priority VARCHAR(20),
    status VARCHAR(20) DEFAULT 'PENDING',
    approved_by VARCHAR(100),
    approved_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Risk overrides table
CREATE TABLE s2p_operations.risk_overrides (
    override_id SERIAL PRIMARY KEY,
    supplier_id VARCHAR(50),
    original_score DECIMAL(5, 2),
    adjusted_score DECIMAL(5, 2),
    reason TEXT,
    created_by VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Audit log table
CREATE TABLE s2p_operations.audit_log (
    audit_id SERIAL PRIMARY KEY,
    entity_type VARCHAR(50),
    entity_id VARCHAR(100),
    action VARCHAR(50),
    old_value JSONB,
    new_value JSONB,
    performed_by VARCHAR(100),
    notes TEXT,
    performed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Match exceptions table
CREATE TABLE s2p_operations.match_exceptions (
    exception_id SERIAL PRIMARY KEY,
    po_id VARCHAR(50),
    invoice_id VARCHAR(50),
    exception_type VARCHAR(50),
    variance_amount DECIMAL(15, 2),
    status VARCHAR(20) DEFAULT 'OPEN',
    resolution TEXT,
    resolved_by VARCHAR(100),
    resolved_at TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create indexes
CREATE INDEX idx_approvals_status ON s2p_operations.pending_approvals(status);
CREATE INDEX idx_exceptions_status ON s2p_operations.match_exceptions(status);
CREATE INDEX idx_audit_entity ON s2p_operations.audit_log(entity_type, entity_id);
```

#### Grant Service Principal Access

The app runs as a Service Principal. Grant it OAuth access:

```sql
-- Enable OAuth authorization
ALTER SYSTEM SET oauth_db_authorization = 'on';

-- Create role for the app
CREATE ROLE app_sp_role;

-- Grant permissions
GRANT ALL ON SCHEMA s2p_operations TO app_sp_role;
GRANT ALL ON ALL TABLES IN SCHEMA s2p_operations TO app_sp_role;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA s2p_operations TO app_sp_role;

-- Associate role with Service Principal client ID
-- Get the client_id from: Workspace Settings > Identity > Service Principals > [App SP] > OAuth
ALTER ROLE app_sp_role SET oauth_app_client_id = '<APP_SP_CLIENT_ID>';
```

#### Update Bundle Variables

After creating Lakebase, update `databricks.yml`:

```yaml
variables:
  lakebase_project_id: "<new_project_id>"
  lakebase_branch_id: "<new_branch_id>"
  lakebase_endpoint: "<new_endpoint>.database.us-east-1.cloud.databricks.com"
  lakebase_endpoint_path: "projects/<project-id>/branches/<branch>/endpoints/primary"
```

### 2. Genie Space Setup

Genie Spaces cannot be created via DABs.

#### Create via UI

1. Go to Workspace > Genie
2. Click "New Space"
3. Name: "S2P Analytics Assistant"
4. Add tables from gold schema:
   - `gold_spend_summary`
   - `gold_supplier_performance`
   - `gold_three_way_match`
   - `gold_payment_aging`
   - `gold_supplier_risk_factors`
   - `silver_suppliers`
   - `silver_contracts`
   - `silver_purchase_orders`
   - `silver_invoices`
   - `supplier_compliance_status`

#### Update Bundle Variables

```yaml
variables:
  genie_space_id: "<new_genie_space_id>"
```

### 3. Model Serving Endpoint

The model endpoint definition is in the bundle, but the model artifact must exist first.

#### Register Model

Ensure the supplier risk scoring model is registered:

```python
import mlflow

# Register model to Unity Catalog
mlflow.set_registry_uri("databricks-uc")
mlflow.register_model(
    "runs:/<run_id>/model",
    f"{catalog}.{operational_schema}.supplier_risk_scorer"
)
```

#### Create Endpoint

The endpoint should be created by the bundle, but can be done manually:

```bash
databricks serving-endpoints create --json '{
  "name": "supplier-risk-scorer",
  "config": {
    "served_entities": [{
      "entity_name": "<catalog>.<schema>.supplier_risk_scorer",
      "entity_version": "1",
      "workload_size": "Small",
      "scale_to_zero_enabled": true
    }]
  }
}'
```

### 4. Service Principal Permissions

Grant the app's Service Principal access to all resources:

| Resource | Permission | How to Grant |
|----------|------------|--------------|
| SQL Warehouse | CAN_USE | Workspace Admin > SQL Warehouses > Permissions |
| Model Endpoint | CAN_QUERY | ML > Serving > Endpoint > Permissions |
| Genie Space | CAN_MANAGE | Genie > Space > Share |
| Unity Catalog Tables | SELECT | `GRANT SELECT ON SCHEMA ... TO <sp>` |
| Unity Catalog Volumes | READ VOLUME, WRITE VOLUME | `GRANT READ VOLUME, WRITE VOLUME ON VOLUME ... TO <sp>` |

### 5. Extract Workspace Org ID

The org ID is needed for dashboard embed URLs. Extract from workspace URL:

```bash
# Get from workspace URL path or API
databricks current-user me --profile your-profile
# Look for workspace_id in the response
```

Update `databricks.yml`:

```yaml
variables:
  workspace_org_id: "<org_id>"
```

---

## Verification Checklist

After deployment, verify:

- [ ] App loads at `https://<app-name>-<org-id>.aws.databricksapps.com`
- [ ] Home page displays without errors
- [ ] Spend Dashboard iframe loads
- [ ] Supplier Risk scoring works (model endpoint accessible)
- [ ] Payment Approvals page connects to Lakebase
- [ ] Invoice Matching shows data from Unity Catalog
- [ ] Compliance page queries work
- [ ] Genie Analytics chat works
- [ ] Audit Log displays entries
- [ ] Architecture page links all work

---

## Troubleshooting

### App won't start

1. Check app logs: `databricks apps get-logs <app-name>`
2. Verify Service Principal has SQL Warehouse access
3. Check if all environment variables are set correctly

### Lakebase connection fails

1. Verify OAuth role is configured
2. Check Service Principal client ID in role
3. Ensure endpoint is reachable from app

### Genie doesn't respond

1. Verify Genie Space ID is correct
2. Check Service Principal has CAN_MANAGE on space
3. Ensure tables are added to the space

### Model endpoint returns 403

1. Grant CAN_QUERY to Service Principal
2. Verify model is deployed and ready
3. Check endpoint is not in "Pending" state

---

## Rollback

To remove deployed resources:

```bash
databricks bundle destroy --target prod
```

Note: This removes bundle-managed resources. Manually created resources (Lakebase, Genie Space) must be deleted separately.
