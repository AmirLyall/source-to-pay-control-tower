# S2P Control Tower - Troubleshooting Guide

This document captures common issues and their solutions for deploying and running the S2P Control Tower.

---

## Issue #1: Lakebase Authentication Failure for Service Principal

**Error:**
```
password authentication failed for user '<service-principal-id>'
```

**Symptoms:**
- App deployed successfully
- Lakebase connection works locally with user credentials
- App's service principal cannot authenticate to Lakebase

**Root Cause:**
The service principal needs a **Lakebase OAuth role** registered in the Lakebase project. Project-level permissions alone are not sufficient.

**Solution:**
Create a Lakebase role for the service principal:

```python
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.postgres import Role, RoleRoleSpec, RoleIdentityType, RoleAuthMethod

w = WorkspaceClient()
sp_application_id = "<service-principal-application-id>"
branch_path = "projects/<project-name>/branches/production"

spec = RoleRoleSpec(
    identity_type=RoleIdentityType.SERVICE_PRINCIPAL,
    postgres_role=sp_application_id,
    auth_method=RoleAuthMethod.LAKEBASE_OAUTH_V1
)
w.postgres.create_role(parent=branch_path, role=Role(spec=spec))
```

**Additionally**, you must grant schema-level permissions within Lakebase:

```python
import psycopg2
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
sp_application_id = "<service-principal-application-id>"
endpoint_path = "projects/<project-name>/branches/production/endpoints/primary"
endpoint = "<your-lakebase-endpoint>.database.us-east-1.cloud.databricks.com"

cred = w.postgres.generate_database_credential(endpoint=endpoint_path)
user = w.current_user.me().user_name

conn = psycopg2.connect(
    host=endpoint, database="databricks_postgres",
    user=user, password=cred.token, sslmode='require', port=5432
)
conn.autocommit = True

with conn.cursor() as cur:
    cur.execute(f'GRANT USAGE ON SCHEMA s2p_operations TO "{sp_application_id}"')
    cur.execute(f'GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA s2p_operations TO "{sp_application_id}"')
    cur.execute(f'GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA s2p_operations TO "{sp_application_id}"')
```

**Key Learning:**
Lakebase requires both (1) a Lakebase OAuth role via the Roles API AND (2) PostgreSQL schema/table grants.

---

## Issue #2: Genie Space Tables Not Added

**Error:**
```
Invalid export proto: data_sources.tables must be sorted by identifier
```

**Root Cause:**
The Genie Space API requires table identifiers to be sorted alphabetically.

**Solution:**
```python
table_identifiers = sorted([
    "catalog.schema.table1",
    "catalog.schema.table2",
])
```

**Key Learning:**
Always sort table identifiers alphabetically when configuring Genie Spaces.

---

## Issue #3: Dashboard Embedding Not Working

**Symptoms:**
- Dashboard created but not rendering in iframe
- Blank space where dashboard should appear

**Solution:**
Use the correct embed URL format:
```python
src = f"{WORKSPACE_URL}/embed/dashboardsv3/{DASHBOARD_ID}?o={ORG_ID}"
```

**Key Learning:**
Dashboard embed URL format: `https://{workspace}/embed/dashboardsv3/{dashboard_id}?o={org_id}`

---

## Issue #4: Model Serving Permission Denied

**Error:**
```
You do not have permission to query the endpoint.
name: supplier-risk-scorer
```

**Root Cause:**
The app's service principal needs explicit `CAN_QUERY` permission on the model serving endpoint.

**Solution:**
```python
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
w.serving_endpoints.update_permissions(
    "supplier-risk-scorer",
    access_control_list=[{
        "service_principal_name": "<sp-name>",
        "permission_level": "CAN_QUERY"
    }]
)
```

---

## Issue #5: Pipeline Fails with Schema Mismatch

**Error:**
```
AnalysisException: cannot resolve 'on_time_delivery_pct' given input columns
```

**Root Cause:**
The data generation notebook is creating data with a different schema than what the pipeline expects.

**Solution:**
Ensure the data generation notebook (`02_generate_synthetic_data.py`) creates all required fields:

**Suppliers must include:**
- `on_time_delivery_pct`
- `quality_score`
- `invoice_accuracy_pct`
- `is_active`
- `onboarded_date`
- `address`

Run the corrected data generation notebook or upload the sample data.

---

## Issue #6: App Fails to Start

**Error in logs:**
```
Error resolving resource specified in app.yaml
```

**Root Cause:**
Invalid resource references in app.yaml.

**Solution:**
Keep app.yaml simple - the Databricks Apps runtime provides authentication automatically:

```yaml
command:
  - python
  - app.py

resources:
  - name: sql-warehouse
    sql_warehouse: <warehouse-id>
  - name: genie-space
    genie_space: <genie-space-id>
```

Don't manually configure authentication env vars.

---

## Issue #7: Unity Catalog Permission Denied

**Error:**
```
User does not have USE CATALOG permission
```

**Solution:**
Grant permissions to the app service principal:

```sql
GRANT USE_CATALOG ON CATALOG <catalog> TO `<sp-name>`;
GRANT USE_SCHEMA ON SCHEMA <catalog>.<schema> TO `<sp-name>`;
GRANT SELECT ON TABLE <catalog>.<schema>.<table> TO `<sp-name>`;
```

Or run the `07_setup_permissions.py` notebook.

---

## Issue #8: Volume Read/Write Permission Denied

**Error:**
```
User does not have READ FILES permission on volume
```

**Solution:**
```sql
GRANT READ_VOLUME ON VOLUME <catalog>.<schema>.raw_data TO `<sp-name>`;
GRANT WRITE_VOLUME ON VOLUME <catalog>.<schema>.raw_data TO `<sp-name>`;
```

---

## Issue #9: Bundle Validation Fails

**Error:**
```
Error: variable 'pipeline_id' is required but not set
```

**Root Cause:**
Some variables are only available after first deployment.

**Solution:**
For first-time deployment:
1. Comment out or remove references to `pipeline_id` in the job that uses `pipeline_task`
2. Deploy the bundle
3. Note the created pipeline ID
4. Update `databricks.yml` with the pipeline ID
5. Redeploy

Or use the deploy-time variable assignment if available.

---

## Issue #10: Sample Data Fallback Anti-Pattern

**Don't do this:**
```python
try:
    data = lakebase_client.get_data()
except Exception:
    data = SAMPLE_DATA  # DON'T DO THIS
```

**Why:**
- Masks real errors
- Creates false sense of working functionality
- Makes debugging harder

**Solution:**
Surface errors clearly:
```python
try:
    data = lakebase_client.get_data()
except Exception as e:
    return dbc.Alert(f"Error: {e}", color="danger")
```

---

## General Debugging Tips

### Check App Logs
```bash
databricks apps get-logs <app-name>
```

### Test Lakebase Connection
```python
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
cred = w.postgres.generate_database_credential(endpoint="projects/<project>/branches/production/endpoints/primary")
print(f"Token generated: {cred.token[:20]}...")
```

### List Service Principal Permissions
```bash
databricks permissions get serving-endpoints/<endpoint-name>
databricks permissions get warehouses/<warehouse-id>
```

### Verify Unity Catalog Access
```sql
SHOW GRANTS ON CATALOG <catalog>;
SHOW GRANTS ON SCHEMA <catalog>.<schema>;
SHOW GRANTS ON TABLE <catalog>.<schema>.<table>;
```

---

## Issue #11: Lakebase Tables Not Created (MANUAL_SETUP_REQUIRED)

**Error:**
The `05_setup_lakebase.py` notebook exits with:
```
MANUAL_SETUP_REQUIRED: Create Lakebase project 's2p-operations-db' via UI
```

**Symptoms:**
- Init job shows setup_lakebase task as "SUCCESS"
- App shows errors like: `relation "s2p_operations.pending_approvals" does not exist`

**Root Cause:**
The notebook cannot create Lakebase projects programmatically in some workspace configurations. It exits early without creating the required tables.

**Solution:**
After manually creating the Lakebase project via UI, run this Python script to create the tables:

```python
from databricks.sdk import WorkspaceClient
import psycopg2

w = WorkspaceClient()
endpoint_path = "projects/s2p-operations-db/branches/production/endpoints/primary"
cred = w.postgres.generate_database_credential(endpoint=endpoint_path)
host = "ep-<your-endpoint>.database.us-east-1.cloud.databricks.com"
user = w.current_user.me().user_name

conn = psycopg2.connect(host=host, database="databricks_postgres",
                        user=user, password=cred.token, sslmode='require', port=5432)
conn.autocommit = True

with conn.cursor() as cur:
    cur.execute("CREATE SCHEMA IF NOT EXISTS s2p_operations")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS s2p_operations.pending_approvals (
            approval_id SERIAL PRIMARY KEY,
            invoice_id VARCHAR(50), supplier_id VARCHAR(50), supplier_name VARCHAR(200),
            amount DECIMAL(15,2), status VARCHAR(20) DEFAULT 'PENDING', priority VARCHAR(20),
            approver VARCHAR(100), approved_by VARCHAR(100), approved_at TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS s2p_operations.match_exceptions (
            exception_id SERIAL PRIMARY KEY,
            invoice_id VARCHAR(50), po_id VARCHAR(50), supplier_id VARCHAR(50),
            exception_type VARCHAR(50), variance_amount DECIMAL(15,2),
            status VARCHAR(20) DEFAULT 'OPEN', resolution TEXT,
            resolved_by VARCHAR(100), resolved_at TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    # Also create risk_overrides and audit_log tables
conn.close()
```

**Key Learning:**
Always verify Lakebase tables exist after the init job completes. Check the notebook output for `MANUAL_SETUP_REQUIRED`.

---

## Issue #12: Service Principal Name Format for SQL GRANTs

**Error:**
```
[PRINCIPAL_DOES_NOT_EXIST] Could not find principal with name app-3g16yf s2p-control-tower
```

**Root Cause:**
SQL GRANT statements don't recognize the service principal display name. You must use the **application ID (UUID)**.

**Solution:**
Find the service principal's application ID:
```bash
databricks apps get <app-name> | grep service_principal
# Output: "service_principal_client_id": "11b3e5cf-eb3e-4d98-8820-b0fd1757f0b0"
```

Use the UUID in GRANT statements:
```sql
-- WRONG: Uses display name
GRANT USE_CATALOG ON CATALOG my_catalog TO `app-3g16yf s2p-control-tower`;

-- CORRECT: Uses application ID (UUID)
GRANT USE_CATALOG ON CATALOG my_catalog TO `11b3e5cf-eb3e-4d98-8820-b0fd1757f0b0`;
```

**Key Learning:**
The `07_setup_permissions.py` notebook uses `sp_name` which is the display name. For manual grants, always use the UUID format.

---

## Issue #13: Dashboard or Genie Space Not Created

**Symptoms:**
- Dashboard link goes to workspace folder instead of dashboard
- Genie tab shows "No spaces found"
- `S2P_DASHBOARD_ID` and `GENIE_SPACE_ID` are empty in app.yaml

**Root Cause:**
The bundle deploy or init job may have failed to create these resources.

**Solution:**

**Dashboard** is deployed automatically via DABs (`resources/dashboard.yml`). After bundle deploy:
1. Get the dashboard ID: `databricks api get /api/2.0/preview/lakeview/dashboards --profile=<profile>`
2. Or find it in the workspace UI under SQL > Dashboards
3. Update `app.yaml`: `S2P_DASHBOARD_ID: <dashboard-id>`

**Genie Space** is created by the init job task `setup_genie_space`. If it failed:
1. Check the notebook output for errors
2. Run the notebook manually: `notebooks/06_setup_genie_space.py`
3. The notebook outputs `GENIE_SPACE_ID:<id>` on success
4. Update `app.yaml`: `GENIE_SPACE_ID: <space-id>`

**If Genie API is not available**, create manually via UI:
1. Go to https://<workspace>/genie
2. Click "+ New" to create a space
3. Add tables: `catalog.s2p_gold.gold_*` tables
4. Copy the space ID from the URL

**Key Learning:**
Dashboard deploys via DABs. Genie Space is created by the init job. Check notebook outputs for IDs.

---

## Issue #14: Dashboard JSON Does Not Support Bundle Variable Substitution

**Symptoms:**
- Dashboard deploy fails with "Reference to undeclared input variable"
- `${var.xxx}` in dashboard JSON causes Terraform errors

**Root Cause:**
Dashboard JSON files (`*.lvdash.json`) are passed through Terraform which interprets `${var.xxx}` as Terraform variables, not DAB variables.

**Solution:**
Use hardcoded catalog/schema values in the dashboard JSON file:

```json
"query": "SELECT * FROM classic_stable_yjf2bi_catalog.s2p_gold.gold_supplier_risk_factors"
```

**Key Learning:**
For multi-workspace deployments, maintain separate dashboard JSON files per target, or update the JSON before deploying to a new workspace.

---

## Issue #15: App.yaml Does Not Support Bundle Variable Substitution

**Symptoms:**
- App shows literal `{CATALOG_NAME}` or `${var.catalog}` in URLs
- Environment variables contain unresolved placeholders

**Root Cause:**
Unlike other bundle resources, `app.yaml` does **NOT** support bundle variable substitution (`${var.xxx}`). Values must be hardcoded.

**Solution:**
In `app.yaml`, use literal values, not variables:

```yaml
# WRONG - variables won't be substituted
env:
  - name: S2P_CATALOG
    value: ${var.catalog}

# CORRECT - use literal values
env:
  - name: S2P_CATALOG
    value: classic_stable_yjf2bi_catalog
```

**Key Learning:**
When deploying to a new workspace, manually update all values in `app.yaml` before running `bundle deploy`.

---

## Issue #15: resource_link() Uses Literal Strings Instead of f-strings

**Symptoms:**
- Clicking resource links shows URLs with literal `{CATALOG_NAME}` text
- Links go to non-existent tables

**Root Cause:**
Bug in `app.py` where `resource_link()` calls use regular strings instead of f-strings:

```python
# WRONG
resource_link("{CATALOG_NAME}.{GOLD_SCHEMA}.gold_supplier_risk_factors", ...)

# CORRECT
resource_link(f"{CATALOG_NAME}.{GOLD_SCHEMA}.gold_supplier_risk_factors", ...)
```

**Solution:**
Search and fix all `resource_link()` calls in `app.py`:
```bash
grep -n 'resource_link("{' app/app.py
```

Change each from `resource_link("{...}"` to `resource_link(f"{...}"`.

**Key Learning:**
When using Python string formatting with variables, always use f-strings (`f"..."`) not plain strings.

---

## Issue #16: SQL Queries Use Non-f-string Format

**Symptoms:**
- Dropdowns show "No results found"
- Tables don't load data
- Queries fail silently with "table not found" errors

**Root Cause:**
SQL queries in `app.py` use `{CATALOG_NAME}` and `{GOLD_SCHEMA}` but the string is NOT an f-string, so the variables aren't substituted:

```python
# WRONG - NOT an f-string
query = """
SELECT * FROM {CATALOG_NAME}.{GOLD_SCHEMA}.gold_supplier_risk_factors
"""
# This queries literal "{CATALOG_NAME}.{GOLD_SCHEMA}.gold_supplier_risk_factors"

# CORRECT - f-string
query = f"""
SELECT * FROM {CATALOG_NAME}.{GOLD_SCHEMA}.gold_supplier_risk_factors
"""
# This queries "classic_stable_yjf2bi_catalog.s2p_gold.gold_supplier_risk_factors"
```

**Solution:**
Search for all queries that use `{CATALOG_NAME}` or `{GOLD_SCHEMA}` and ensure they are f-strings:
```bash
grep -n 'query = """' app/app.py
# Check each one has 'f"""' prefix, not just '"""'
```

**Key Learning:**
Always verify SQL queries that reference Python variables are f-strings.

---

## Issue #17: Init Job Task Failures (Node Type, Paths, Permissions)

**Common errors during init job:**

### Missing node_type_id
```
Error: node_type_id is required for new_cluster
```
**Fix:** Add `node_type_id: i3.xlarge` to all cluster definitions in job YAML.

### Notebook path not found
```
Error: Notebook not found: ../notebooks/01_create_schemas.py
```
**Fix:** Use relative paths from the bundle root: `../../notebooks/01_create_schemas.py`

### Unity Catalog access denied on cluster
```
Error: Table or view not found: catalog.schema.table
```
**Fix:** Add `data_security_mode: SINGLE_USER` to cluster config for Unity Catalog access.

### ModuleNotFoundError after pip install
```
ModuleNotFoundError: No module named 'mlflow'
```
**Fix:** Move widget/parameter reading AFTER the `%pip install` and `restartPython()` cells.

---

## Pre-Deployment Checklist

Before deploying to a new workspace:

- [ ] Update `databricks.yml` target with correct `warehouse_id`, `catalog`, `lakebase_*` values
- [ ] Update `app.yaml` with literal values (no `${var.xxx}` - these don't get substituted)
- [ ] Verify job YAMLs have `node_type_id` and `data_security_mode` on all clusters
- [ ] Create Lakebase project manually via UI (if not using existing one)

After `bundle deploy` and init job:

- [ ] Check init job task outputs for any `MANUAL_SETUP_REQUIRED` messages
- [ ] Verify Lakebase tables exist (if setup_lakebase failed, run tables creation script manually)
- [ ] Get Dashboard ID from deploy output or API, update `app.yaml`
- [ ] Get Genie Space ID from `setup_genie_space` notebook output, update `app.yaml`
- [ ] Run `07_setup_permissions.py` with service principal **UUID** (not display name)
- [ ] Redeploy bundle after updating `app.yaml`
- [ ] Restart app to pick up new environment variables

---

## Automated Validation

After deployment, run the validation script to verify everything works:

```bash
# Run validation script
python scripts/validate_deployment.py --profile=<your-profile> --target=<target-name>

# Example:
python scripts/validate_deployment.py --profile=fe-vm-classic-stable --target=classic-stable
```

The validation checks:
- Unity Catalog tables exist with correct schemas
- Dashboard SQL queries execute successfully
- Dashboard is deployed and published
- App is running with active compute
- Lakebase tables exist and are accessible

**The init job also includes a `validate_deployment` task** that runs these same checks after all other tasks complete.

---

## Issue #17: Lakeview Dashboard Widgets Show "Describe the visualization..."

**Symptoms:**
- Dashboard deployed successfully
- SQL queries work correctly when tested manually
- Counter widgets show "Describe the visualization..." instead of values
- Some widgets (like bar charts) work but others don't

**Root Cause:**
The Lakeview dashboard JSON widget specs have strict version and format requirements:
- Counter widgets MUST use `version: 2` (NOT 3)
- Table widgets MUST use `version: 2` (NOT 3)
- Bar/Line/Pie charts use `version: 3`
- Field expressions need backticks around column names (e.g., `` `total_suppliers` ``)
- Counter widgets with pre-aggregated data need `"disaggregated": true`
- All widgets should have `"frame": {"showTitle": true, "title": "..."}`

**Solution:**
Fix the widget specs in the `.lvdash.json` file:

```json
// WRONG - Counter with version 3
{
  "spec": {
    "version": 3,
    "widgetType": "counter",
    "encodings": {
      "value": {"fieldName": "total_suppliers", "displayName": "Total"}
    }
  }
}

// CORRECT - Counter with version 2 and proper format
{
  "spec": {
    "version": 2,
    "widgetType": "counter",
    "encodings": {
      "value": {"fieldName": "total_suppliers", "displayName": "Total"}
    },
    "frame": {"showTitle": true, "title": "Total Suppliers"}
  }
}
```

Also fix field expressions to use backticks:
```json
// WRONG
{"name": "total_suppliers", "expression": "total_suppliers"}

// CORRECT
{"name": "total_suppliers", "expression": "`total_suppliers`"}
```

**Key Learning:**
Lakeview widget version requirements are strict. Always use version 2 for counters/tables, version 3 for charts. Refer to the AI/BI Dashboard skill documentation for correct widget formats.

---

## Issue #18: ai_parse_document Unknown Options Error

**Error:**
```
[AI_FUNCTION_COMPILATION_ERROR] An error occurred while compiling the AI function: INVALID_ARGUMENT:
ai_parse_document allows the following options: 'clientId', 'descriptionElementTypes',
'imageOutputPath', 'pageRange', 'version', but got unknown options: 'mode', 'outputFormat'.
```

**Root Cause:**
The `ai_parse_document()` function no longer accepts `mode` and `outputFormat` parameters. These were either removed or renamed.

**Solution:**
Update the document parsing code to not pass unsupported options:

```python
# WRONG - Invalid options
parse_query = f"""
SELECT ai_parse_document(
    content,
    map('mode', 'STANDARD', 'outputFormat', 'MARKDOWN')
) AS parsed_content
FROM read_files('{volume_path}', format => 'binaryFile')
"""

# CORRECT - No invalid options
parse_query = f"""
SELECT ai_parse_document(content) AS parsed_content
FROM read_files('{volume_path}', format => 'binaryFile')
"""
```

**Valid Options (as of 2025):**
- `clientId` - Client identifier
- `descriptionElementTypes` - Element types to describe
- `imageOutputPath` - Path for output images
- `pageRange` - Page range to process
- `version` - API version

**Key Learning:**
Check the current `ai_parse_document` documentation for valid options before deployment. Function signatures can change between Databricks Runtime versions.

---

## Issue #19: Genie Space Creation Requires Manual Setup

**Symptoms:**
- Genie tab shows "No spaces found"
- Notebook exits with `MANUAL_SETUP_REQUIRED`
- API returns format errors for serialized_space

**Root Cause:**
The Genie Space creation API requires a complex `serialized_space` format that matches the export format of existing spaces. Creating from scratch programmatically is difficult without an existing template.

**Solution:**
Create the Genie Space manually via UI:

1. Go to `https://<workspace>/genie`
2. Click `+ New` to create a new space
3. Name: "S2P Control Tower Analytics"
4. Add tables:
   - `catalog.s2p_gold.gold_spend_summary`
   - `catalog.s2p_gold.gold_supplier_performance`
   - `catalog.s2p_gold.gold_supplier_risk_factors`
   - `catalog.s2p_gold.gold_three_way_match`
   - `catalog.s2p_gold.supplier_compliance_status`
5. Copy the space ID from the URL
6. Update `app.yaml` with the space ID:
   ```yaml
   - name: GENIE_SPACE_ID
     value: "<space-id>"
   ```
7. Redeploy the bundle

**Key Learning:**
Genie Space creation via API requires the export format. For initial setup, create via UI and update the app configuration.

---

## Issue #20: Lakebase Schema Permission Denied

**Error:**
```
Lakebase Error: permission denied for schema s2p_operations LINE 2: SELECT * FROM s2p_operations.pending_approvals ^
```

**Root Cause:**
The service principal has a Lakebase OAuth role but lacks PostgreSQL-level grants on the schema and tables.

**Solution:**
Grant schema permissions (in addition to creating the Lakebase role):

```python
import psycopg2
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
sp_id = "<service-principal-application-id>"  # The UUID

cred = w.postgres.generate_database_credential(endpoint="projects/<project>/branches/production/endpoints/primary")
conn = psycopg2.connect(host="<endpoint>", database="databricks_postgres", user=w.current_user.me().user_name, password=cred.token, sslmode='require', port=5432)
conn.autocommit = True

with conn.cursor() as cur:
    cur.execute(f'GRANT USAGE ON SCHEMA s2p_operations TO "{sp_id}"')
    cur.execute(f'GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA s2p_operations TO "{sp_id}"')
    cur.execute(f'GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA s2p_operations TO "{sp_id}"')
    cur.execute(f'ALTER DEFAULT PRIVILEGES IN SCHEMA s2p_operations GRANT ALL PRIVILEGES ON TABLES TO "{sp_id}"')
conn.close()
```

**Key Learning:**
Lakebase service principal access requires BOTH a Lakebase OAuth role AND PostgreSQL GRANT statements on schemas/tables.

---

## Issue #21: Compliance Records Not Saving (Table MODIFY Permission)

**Symptoms:**
- "Record Saved Successfully" message appears in UI
- But record doesn't appear in compliance table
- Compliance metrics stay at 0

**Root Cause:**
The app's service principal lacks MODIFY permission on the `supplier_compliance_status` table. The statement execution API silently succeeds even when the INSERT fails due to permissions.

**Solution:**
Grant MODIFY and SELECT permissions to the app's service principal:

```sql
-- Get service principal ID from: databricks apps get <app-name> | grep service_principal_client_id
GRANT MODIFY ON TABLE <catalog>.<schema>.supplier_compliance_status TO `<service-principal-client-id>`;
GRANT SELECT ON TABLE <catalog>.<schema>.supplier_compliance_status TO `<service-principal-client-id>`;
```

Example:
```sql
GRANT MODIFY ON TABLE classic_stable_yjf2bi_catalog.s2p_gold.supplier_compliance_status TO `11b3e5cf-eb3e-4d98-8820-b0fd1757f0b0`;
GRANT SELECT ON TABLE classic_stable_yjf2bi_catalog.s2p_gold.supplier_compliance_status TO `11b3e5cf-eb3e-4d98-8820-b0fd1757f0b0`;
```

**Key Learning:**
Table-level permissions (SELECT, MODIFY) must be granted explicitly to the app's service principal via Unity Catalog GRANT commands. Unlike volumes which can be specified in app.yaml resources, table permissions require separate GRANT statements.

---

## Issue #22: SQL Queries Missing f-string Prefix

**Symptoms:**
- Metrics show 0 even though data exists in tables
- SQL errors like "table not found: {Config.get_table('gold', 'supplier_compliance_status')}"

**Root Cause:**
SQL query strings using Python format variables like `{Config.get_table(...)}` need the `f` prefix to become f-strings.

**Solution:**
Change:
```python
query = """SELECT * FROM {Config.get_table('gold', 'table_name')}"""
```
To:
```python
query = f"""SELECT * FROM {Config.get_table('gold', 'table_name')}"""
```

**Key Learning:**
Always verify SQL queries use f-strings when they include Python variables. The literal `{...}` in the query string is a clear sign of a missing `f` prefix.

---

## Getting Help

1. Run the validation script first: `python scripts/validate_deployment.py --profile=<profile>`
2. Check the app logs: `databricks apps get-logs <app-name>`
3. Review validation results for specific failures
4. Check this troubleshooting guide for known issues
5. Check Databricks documentation for specific error messages
