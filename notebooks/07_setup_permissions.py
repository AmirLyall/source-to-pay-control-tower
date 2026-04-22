# Databricks notebook source
# MAGIC %md
# MAGIC # Setup Service Principal Permissions
# MAGIC
# MAGIC This notebook grants all required permissions to the app's service principal.
# MAGIC Run this AFTER deploying the app and other resources.
# MAGIC
# MAGIC **Permissions granted:**
# MAGIC - SQL Warehouse: CAN_USE
# MAGIC - Unity Catalog: USE_CATALOG, USE_SCHEMA, SELECT on tables
# MAGIC - Volumes: READ_VOLUME, WRITE_VOLUME
# MAGIC - Model Serving: CAN_QUERY (if endpoint exists)
# MAGIC - Genie Space: CAN_MANAGE (if space exists)
# MAGIC - Pipeline: CAN_MANAGE (if pipeline exists)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install Dependencies

# COMMAND ----------

# MAGIC %pip install databricks-sdk
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("app_name", "s2p-control-tower", "App Name")
dbutils.widgets.text("catalog", "", "Catalog Name")
dbutils.widgets.text("bronze_schema", "s2p_bronze", "Bronze Schema")
dbutils.widgets.text("silver_schema", "s2p_silver", "Silver Schema")
dbutils.widgets.text("gold_schema", "s2p_gold", "Gold Schema")
dbutils.widgets.text("operational_schema", "s2p_operational", "Operational Schema")
dbutils.widgets.text("warehouse_id", "", "SQL Warehouse ID")
dbutils.widgets.text("genie_space_id", "", "Genie Space ID (optional)")
dbutils.widgets.text("model_endpoint_name", "supplier-risk-scorer", "Model Endpoint Name (optional)")
dbutils.widgets.text("pipeline_id", "", "Pipeline ID (optional)")

app_name = dbutils.widgets.get("app_name")
catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")
silver_schema = dbutils.widgets.get("silver_schema")
gold_schema = dbutils.widgets.get("gold_schema")
operational_schema = dbutils.widgets.get("operational_schema")
warehouse_id = dbutils.widgets.get("warehouse_id")
genie_space_id = dbutils.widgets.get("genie_space_id")
model_endpoint_name = dbutils.widgets.get("model_endpoint_name")
pipeline_id = dbutils.widgets.get("pipeline_id")

# Use workspace default catalog if not specified
if not catalog:
    catalog = spark.sql("SELECT current_catalog()").collect()[0][0]

print(f"Setting up permissions for app: {app_name}")
print(f"Catalog: {catalog}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize SDK and Get App Service Principal

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.iam import PermissionLevel
from databricks.sdk.service.catalog import SecurableType, PermissionsChange

# Use explicit authentication on Databricks
w = WorkspaceClient(
    host=spark.conf.get("spark.databricks.workspaceUrl"),
    token=dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
)

# Get the app's service principal
print(f"Looking up app: {app_name}")
try:
    app = w.apps.get(name=app_name)
    sp_id = app.service_principal_id
    sp_name = app.service_principal_name
    print(f"App service principal ID: {sp_id}")
    print(f"App service principal name: {sp_name}")
except Exception as e:
    print(f"Could not get app: {e}")
    print("Make sure the app is deployed first!")
    dbutils.notebook.exit(f"ERROR: App '{app_name}' not found")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grant SQL Warehouse Access

# COMMAND ----------

if warehouse_id:
    print(f"\nGranting CAN_USE on SQL Warehouse: {warehouse_id}")
    try:
        # Get current permissions
        current = w.warehouses.get_permissions(warehouse_id)

        # Add service principal
        w.warehouses.update_permissions(
            warehouse_id,
            access_control_list=[
                {
                    "service_principal_name": sp_name,
                    "permission_level": "CAN_USE"
                }
            ]
        )
        print("  Granted CAN_USE on SQL Warehouse")
    except Exception as e:
        print(f"  Error: {e}")
else:
    print("\nSkipping SQL Warehouse (no warehouse_id provided)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grant Unity Catalog Permissions

# COMMAND ----------

# Grant USE_CATALOG
print(f"\nGranting USE_CATALOG on: {catalog}")
try:
    spark.sql(f"GRANT USE_CATALOG ON CATALOG {catalog} TO `{sp_name}`")
    print("  Granted USE_CATALOG")
except Exception as e:
    print(f"  Error: {e}")

# Grant USE_SCHEMA on all schemas
schemas = [bronze_schema, silver_schema, gold_schema, operational_schema]
for schema in schemas:
    print(f"\nGranting USE_SCHEMA on: {catalog}.{schema}")
    try:
        spark.sql(f"GRANT USE_SCHEMA ON SCHEMA {catalog}.{schema} TO `{sp_name}`")
        print("  Granted USE_SCHEMA")
    except Exception as e:
        print(f"  Error: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grant Table Permissions

# COMMAND ----------

# Grant SELECT on all tables in gold schema
print(f"\nGranting SELECT on all tables in {catalog}.{gold_schema}")
try:
    tables = spark.sql(f"SHOW TABLES IN {catalog}.{gold_schema}").collect()
    for table_row in tables:
        table_name = table_row.tableName
        full_table = f"{catalog}.{gold_schema}.{table_name}"
        try:
            spark.sql(f"GRANT SELECT ON TABLE {full_table} TO `{sp_name}`")
            print(f"  Granted SELECT on {table_name}")
        except Exception as e:
            print(f"  Error on {table_name}: {e}")
except Exception as e:
    print(f"  Error listing tables: {e}")

# Grant SELECT on silver tables too (for some app features)
print(f"\nGranting SELECT on all tables in {catalog}.{silver_schema}")
try:
    tables = spark.sql(f"SHOW TABLES IN {catalog}.{silver_schema}").collect()
    for table_row in tables:
        table_name = table_row.tableName
        full_table = f"{catalog}.{silver_schema}.{table_name}"
        try:
            spark.sql(f"GRANT SELECT ON TABLE {full_table} TO `{sp_name}`")
            print(f"  Granted SELECT on {table_name}")
        except Exception as e:
            print(f"  Error on {table_name}: {e}")
except Exception as e:
    print(f"  Error listing tables: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grant Volume Permissions

# COMMAND ----------

# Grant on raw_data volume
print(f"\nGranting READ_VOLUME, WRITE_VOLUME on: {catalog}.{bronze_schema}.raw_data")
try:
    spark.sql(f"GRANT READ_VOLUME ON VOLUME {catalog}.{bronze_schema}.raw_data TO `{sp_name}`")
    spark.sql(f"GRANT WRITE_VOLUME ON VOLUME {catalog}.{bronze_schema}.raw_data TO `{sp_name}`")
    print("  Granted READ_VOLUME, WRITE_VOLUME")
except Exception as e:
    print(f"  Error: {e}")

# Grant on supplier_documents volume
print(f"\nGranting READ_VOLUME, WRITE_VOLUME on: {catalog}.{bronze_schema}.supplier_documents")
try:
    spark.sql(f"GRANT READ_VOLUME ON VOLUME {catalog}.{bronze_schema}.supplier_documents TO `{sp_name}`")
    spark.sql(f"GRANT WRITE_VOLUME ON VOLUME {catalog}.{bronze_schema}.supplier_documents TO `{sp_name}`")
    print("  Granted READ_VOLUME, WRITE_VOLUME")
except Exception as e:
    print(f"  Error: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grant Model Serving Endpoint Access (if exists)

# COMMAND ----------

if model_endpoint_name:
    print(f"\nGranting CAN_QUERY on model endpoint: {model_endpoint_name}")
    try:
        # Check if endpoint exists
        endpoint = w.serving_endpoints.get(model_endpoint_name)
        if endpoint:
            w.serving_endpoints.update_permissions(
                model_endpoint_name,
                access_control_list=[
                    {
                        "service_principal_name": sp_name,
                        "permission_level": "CAN_QUERY"
                    }
                ]
            )
            print("  Granted CAN_QUERY on model endpoint")
    except Exception as e:
        print(f"  Endpoint not found or error: {e}")
        print("  (This is OK if you haven't created the serving endpoint yet)")
else:
    print("\nSkipping model endpoint (no endpoint name provided)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grant Genie Space Access (if exists)

# COMMAND ----------

if genie_space_id:
    print(f"\nGranting CAN_MANAGE on Genie Space: {genie_space_id}")
    try:
        w.genie.update_permissions(
            genie_space_id,
            access_control_list=[
                {
                    "service_principal_name": sp_name,
                    "permission_level": "CAN_MANAGE"
                }
            ]
        )
        print("  Granted CAN_MANAGE on Genie Space")
    except Exception as e:
        print(f"  Error: {e}")
        print("  (This is OK if you haven't created the Genie Space yet)")
else:
    print("\nSkipping Genie Space (no space ID provided)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Grant Pipeline Access (if exists)

# COMMAND ----------

if pipeline_id:
    print(f"\nGranting CAN_MANAGE on Pipeline: {pipeline_id}")
    try:
        w.pipelines.update_permissions(
            pipeline_id,
            access_control_list=[
                {
                    "service_principal_name": sp_name,
                    "permission_level": "CAN_MANAGE"
                }
            ]
        )
        print("  Granted CAN_MANAGE on Pipeline")
    except Exception as e:
        print(f"  Error: {e}")
else:
    print("\nSkipping Pipeline (no pipeline ID provided)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("\n" + "=" * 60)
print("Permission Setup Complete!")
print("=" * 60)

print(f"\nService Principal: {sp_name}")
print(f"\nPermissions granted:")
print(f"  - USE_CATALOG on {catalog}")
for schema in schemas:
    print(f"  - USE_SCHEMA on {catalog}.{schema}")
print(f"  - SELECT on all gold and silver tables")
print(f"  - READ_VOLUME, WRITE_VOLUME on volumes")
if warehouse_id:
    print(f"  - CAN_USE on SQL Warehouse {warehouse_id}")
if model_endpoint_name:
    print(f"  - CAN_QUERY on model endpoint {model_endpoint_name} (if exists)")
if genie_space_id:
    print(f"  - CAN_MANAGE on Genie Space {genie_space_id} (if exists)")
if pipeline_id:
    print(f"  - CAN_MANAGE on Pipeline {pipeline_id}")

print("\n" + "=" * 60)
print("NOTE: Lakebase OAuth permissions must be configured separately")
print("in the Lakebase project settings.")
print("=" * 60)
