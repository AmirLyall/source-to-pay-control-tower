# Databricks notebook source
# MAGIC %md
# MAGIC # Validate S2P Control Tower Deployment
# MAGIC
# MAGIC This notebook validates that all components are correctly deployed and working.
# MAGIC Run this after the init job to verify the deployment is successful.
# MAGIC
# MAGIC **Validates:**
# MAGIC - Unity Catalog tables exist with correct schemas
# MAGIC - SQL queries execute successfully
# MAGIC - Lakebase tables exist and are accessible
# MAGIC - Dashboard is deployed and queries work
# MAGIC - Permissions are correctly granted
# MAGIC - App is running

# COMMAND ----------

# MAGIC %pip install databricks-sdk psycopg2-binary requests
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog Name")
dbutils.widgets.text("gold_schema", "s2p_gold", "Gold Schema")
dbutils.widgets.text("bronze_schema", "s2p_bronze", "Bronze Schema")
dbutils.widgets.text("warehouse_id", "", "SQL Warehouse ID")
dbutils.widgets.text("app_name", "s2p-control-tower", "App Name")
dbutils.widgets.text("dashboard_id", "", "Dashboard ID")
dbutils.widgets.text("lakebase_endpoint", "", "Lakebase Endpoint")
dbutils.widgets.text("lakebase_endpoint_path", "", "Lakebase Endpoint Path")

catalog = dbutils.widgets.get("catalog")
gold_schema = dbutils.widgets.get("gold_schema")
bronze_schema = dbutils.widgets.get("bronze_schema")
warehouse_id = dbutils.widgets.get("warehouse_id")
app_name = dbutils.widgets.get("app_name")
dashboard_id = dbutils.widgets.get("dashboard_id")
lakebase_endpoint = dbutils.widgets.get("lakebase_endpoint")
lakebase_endpoint_path = dbutils.widgets.get("lakebase_endpoint_path")

if not catalog:
    catalog = spark.sql("SELECT current_catalog()").collect()[0][0]

print(f"Validating deployment for catalog: {catalog}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize

# COMMAND ----------

from databricks.sdk import WorkspaceClient
import json
import requests

w = WorkspaceClient(
    host=spark.conf.get("spark.databricks.workspaceUrl"),
    token=dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
)

workspace_url = f"https://{spark.conf.get('spark.databricks.workspaceUrl')}"
token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()

validation_results = []

def log_result(component: str, check: str, passed: bool, message: str = ""):
    """Log a validation result"""
    status = "PASS" if passed else "FAIL"
    result = {"component": component, "check": check, "status": status, "message": message}
    validation_results.append(result)
    icon = "✅" if passed else "❌"
    print(f"{icon} [{component}] {check}: {message if message else status}")
    return passed

def run_sql(query: str) -> tuple:
    """Execute SQL and return (success, result_or_error)"""
    try:
        result = spark.sql(query).collect()
        return True, result
    except Exception as e:
        return False, str(e)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Validate Unity Catalog Tables

# COMMAND ----------

print("=" * 60)
print("1. VALIDATING UNITY CATALOG TABLES")
print("=" * 60)

# Expected tables and their required columns
expected_tables = {
    f"{catalog}.{gold_schema}.gold_supplier_risk_factors": [
        "supplier_id", "supplier_name", "calculated_risk_score", "current_risk_tier",
        "on_time_delivery_pct", "master_quality_score"
    ],
    f"{catalog}.{gold_schema}.gold_spend_summary": [
        "supplier_id", "supplier_name", "supplier_category", "total_spend"
    ],
    f"{catalog}.{gold_schema}.gold_supplier_performance": [
        "supplier_id", "supplier_name"
    ],
    f"{catalog}.{gold_schema}.gold_three_way_match": [
        "po_id", "invoice_id"
    ],
    f"{catalog}.{gold_schema}.supplier_compliance_status": [
        "supplier_id", "certification_type", "status"
    ],
    f"{catalog}.{bronze_schema}.raw_data": None,  # Volume, not table
    f"{catalog}.{bronze_schema}.supplier_documents": None,  # Volume, not table
}

for table_name, required_columns in expected_tables.items():
    if required_columns is None:
        # Skip volumes
        continue

    # Check table exists
    success, result = run_sql(f"DESCRIBE {table_name}")
    if not success:
        log_result("Unity Catalog", f"Table {table_name} exists", False, result)
        continue

    log_result("Unity Catalog", f"Table {table_name} exists", True)

    # Check required columns
    actual_columns = [row.col_name for row in result]
    missing_columns = [col for col in required_columns if col not in actual_columns]

    if missing_columns:
        log_result("Unity Catalog", f"Table {table_name} has required columns", False,
                   f"Missing: {missing_columns}")
    else:
        log_result("Unity Catalog", f"Table {table_name} has required columns", True)

    # Check table has data
    success, result = run_sql(f"SELECT COUNT(*) as cnt FROM {table_name}")
    if success and result[0].cnt > 0:
        log_result("Unity Catalog", f"Table {table_name} has data", True, f"{result[0].cnt} rows")
    else:
        log_result("Unity Catalog", f"Table {table_name} has data", False, "No data")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Validate Dashboard SQL Queries

# COMMAND ----------

print("\n" + "=" * 60)
print("2. VALIDATING DASHBOARD SQL QUERIES")
print("=" * 60)

dashboard_queries = {
    "supplier_counts": f"SELECT COUNT(DISTINCT supplier_id) AS total_suppliers FROM {catalog}.{gold_schema}.gold_supplier_risk_factors",
    "risk_summary": f"SELECT COUNT(CASE WHEN calculated_risk_score >= 70 THEN 1 END) AS high_risk_count, ROUND(AVG(calculated_risk_score), 1) AS avg_risk_score FROM {catalog}.{gold_schema}.gold_supplier_risk_factors",
    "risk_distribution": f"SELECT current_risk_tier, COUNT(*) AS supplier_count FROM {catalog}.{gold_schema}.gold_supplier_risk_factors GROUP BY current_risk_tier",
    "top_risk_suppliers": f"SELECT supplier_name, calculated_risk_score, on_time_delivery_pct, master_quality_score FROM {catalog}.{gold_schema}.gold_supplier_risk_factors ORDER BY calculated_risk_score DESC LIMIT 10",
    "spend_by_category": f"SELECT supplier_category, SUM(total_spend) AS total_spend FROM {catalog}.{gold_schema}.gold_spend_summary GROUP BY supplier_category ORDER BY total_spend DESC LIMIT 8",
    "compliance_status": f"SELECT status, COUNT(*) AS cert_count FROM {catalog}.{gold_schema}.supplier_compliance_status GROUP BY status",
}

for query_name, query in dashboard_queries.items():
    success, result = run_sql(query)
    if success:
        row_count = len(result)
        log_result("Dashboard Queries", f"Query '{query_name}' executes", True, f"{row_count} rows returned")
    else:
        log_result("Dashboard Queries", f"Query '{query_name}' executes", False, result)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Validate Lakebase Tables

# COMMAND ----------

print("\n" + "=" * 60)
print("3. VALIDATING LAKEBASE TABLES")
print("=" * 60)

if lakebase_endpoint and lakebase_endpoint_path:
    try:
        import psycopg2

        # Get credentials
        cred = w.postgres.generate_database_credential(endpoint=lakebase_endpoint_path)
        user = w.current_user.me().user_name

        conn = psycopg2.connect(
            host=lakebase_endpoint,
            database="databricks_postgres",
            user=user,
            password=cred.token,
            sslmode='require',
            port=5432
        )

        log_result("Lakebase", "Connection successful", True)

        # Check required tables
        lakebase_tables = ["s2p_operations.pending_approvals", "s2p_operations.match_exceptions",
                          "s2p_operations.risk_overrides", "s2p_operations.audit_log"]

        with conn.cursor() as cur:
            for table in lakebase_tables:
                try:
                    cur.execute(f"SELECT COUNT(*) FROM {table}")
                    count = cur.fetchone()[0]
                    log_result("Lakebase", f"Table {table} exists", True, f"{count} rows")
                except Exception as e:
                    log_result("Lakebase", f"Table {table} exists", False, str(e))

        conn.close()

    except Exception as e:
        log_result("Lakebase", "Connection successful", False, str(e))
else:
    log_result("Lakebase", "Configuration provided", False, "Missing endpoint or endpoint_path")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Validate Dashboard

# COMMAND ----------

print("\n" + "=" * 60)
print("4. VALIDATING DASHBOARD")
print("=" * 60)

if dashboard_id:
    try:
        headers = {"Authorization": f"Bearer {token}"}

        # Check dashboard exists
        response = requests.get(
            f"{workspace_url}/api/2.0/lakeview/dashboards/{dashboard_id}",
            headers=headers
        )

        if response.status_code == 200:
            dashboard = response.json()
            log_result("Dashboard", "Dashboard exists", True, dashboard.get("display_name", ""))

            # Check if published
            pub_response = requests.get(
                f"{workspace_url}/api/2.0/lakeview/dashboards/{dashboard_id}/published",
                headers=headers
            )
            if pub_response.status_code == 200:
                log_result("Dashboard", "Dashboard is published", True)
            else:
                log_result("Dashboard", "Dashboard is published", False, "Not published")
        else:
            log_result("Dashboard", "Dashboard exists", False, f"Status {response.status_code}")

    except Exception as e:
        log_result("Dashboard", "Dashboard exists", False, str(e))
else:
    log_result("Dashboard", "Dashboard ID provided", False, "No dashboard_id parameter")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Validate App

# COMMAND ----------

print("\n" + "=" * 60)
print("5. VALIDATING APP")
print("=" * 60)

if app_name:
    try:
        app = w.apps.get(name=app_name)

        log_result("App", "App exists", True, f"ID: {app.id}")

        # Check app status
        if hasattr(app, 'app_status') and app.app_status:
            state = app.app_status.state.value if hasattr(app.app_status.state, 'value') else str(app.app_status.state)
            if state == "RUNNING":
                log_result("App", "App is running", True)
            else:
                log_result("App", "App is running", False, f"State: {state}")

        # Check compute status
        if hasattr(app, 'compute_status') and app.compute_status:
            compute_state = app.compute_status.state.value if hasattr(app.compute_status.state, 'value') else str(app.compute_status.state)
            if compute_state == "ACTIVE":
                log_result("App", "App compute is active", True)
            else:
                log_result("App", "App compute is active", False, f"State: {compute_state}")

        # Get service principal for permission checks
        sp_id = app.service_principal_client_id
        log_result("App", "Service principal ID", True, sp_id)

    except Exception as e:
        log_result("App", "App exists", False, str(e))
else:
    log_result("App", "App name provided", False, "No app_name parameter")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Validate Permissions

# COMMAND ----------

print("\n" + "=" * 60)
print("6. VALIDATING PERMISSIONS")
print("=" * 60)

# Check if app service principal has required permissions
try:
    app = w.apps.get(name=app_name)
    sp_id = app.service_principal_client_id

    # Test query as would be done by the app (using the current user as proxy)
    # In a real scenario, we'd impersonate the SP, but we can at least verify tables are accessible

    test_queries = [
        (f"SELECT 1 FROM {catalog}.{gold_schema}.gold_supplier_risk_factors LIMIT 1", "SELECT on gold tables"),
        (f"SELECT 1 FROM {catalog}.{gold_schema}.supplier_compliance_status LIMIT 1", "SELECT on compliance table"),
    ]

    for query, description in test_queries:
        success, result = run_sql(query)
        log_result("Permissions", description, success, "" if success else result)

except Exception as e:
    log_result("Permissions", "Permission validation", False, str(e))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("\n" + "=" * 60)
print("VALIDATION SUMMARY")
print("=" * 60)

passed = sum(1 for r in validation_results if r["status"] == "PASS")
failed = sum(1 for r in validation_results if r["status"] == "FAIL")
total = len(validation_results)

print(f"\nTotal checks: {total}")
print(f"Passed: {passed} ✅")
print(f"Failed: {failed} ❌")
print(f"Success rate: {100*passed/total:.1f}%")

if failed > 0:
    print("\n" + "-" * 60)
    print("FAILED CHECKS:")
    print("-" * 60)
    for r in validation_results:
        if r["status"] == "FAIL":
            print(f"  ❌ [{r['component']}] {r['check']}: {r['message']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Output Results

# COMMAND ----------

# Return results as JSON for programmatic consumption
import json

output = {
    "summary": {
        "total": total,
        "passed": passed,
        "failed": failed,
        "success_rate": 100*passed/total
    },
    "results": validation_results,
    "failed_checks": [r for r in validation_results if r["status"] == "FAIL"]
}

if failed == 0:
    print("\n🎉 ALL VALIDATION CHECKS PASSED!")
    dbutils.notebook.exit(json.dumps({"status": "SUCCESS", "details": output}))
else:
    print(f"\n⚠️ {failed} VALIDATION CHECKS FAILED - Review errors above")
    dbutils.notebook.exit(json.dumps({"status": "FAILED", "details": output}))
