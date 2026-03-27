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

**Key Learning:**
Lakebase requires explicit role registration via the Lakebase Roles API, not just IAM permissions.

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

## Getting Help

1. Check the app logs first
2. Verify all permissions are granted
3. Test each component independently (pipeline, Lakebase, model serving)
4. Review this troubleshooting guide
5. Check Databricks documentation for specific error messages
