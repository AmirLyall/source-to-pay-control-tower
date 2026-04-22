# Databricks notebook source
# MAGIC %md
# MAGIC # Setup Genie Space for S2P Control Tower
# MAGIC
# MAGIC This notebook creates a Genie Space with the S2P gold tables for natural language querying.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog Name")
dbutils.widgets.text("gold_schema", "s2p_gold", "Gold Schema Name")
dbutils.widgets.text("warehouse_id", "", "SQL Warehouse ID")
dbutils.widgets.text("genie_space_name", "S2P Control Tower Analytics", "Genie Space Name")

catalog = dbutils.widgets.get("catalog")
gold_schema = dbutils.widgets.get("gold_schema")
warehouse_id = dbutils.widgets.get("warehouse_id")
genie_space_name = dbutils.widgets.get("genie_space_name")

# Use workspace default catalog if not specified
if not catalog:
    catalog = spark.sql("SELECT current_catalog()").collect()[0][0]

print(f"Catalog: {catalog}")
print(f"Gold Schema: {gold_schema}")
print(f"Warehouse ID: {warehouse_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install Dependencies

# COMMAND ----------

# MAGIC %pip install databricks-sdk requests
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Re-read parameters after Python restart

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")
gold_schema = dbutils.widgets.get("gold_schema")
warehouse_id = dbutils.widgets.get("warehouse_id")
genie_space_name = dbutils.widgets.get("genie_space_name")

if not catalog:
    catalog = spark.sql("SELECT current_catalog()").collect()[0][0]

print(f"Creating Genie Space: {genie_space_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize SDK

# COMMAND ----------

from databricks.sdk import WorkspaceClient
import requests
import json

# Initialize with explicit credentials for notebook environment
w = WorkspaceClient(
    host=spark.conf.get("spark.databricks.workspaceUrl"),
    token=dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
)

workspace_url = f"https://{spark.conf.get('spark.databricks.workspaceUrl')}"
token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()

print(f"Workspace: {workspace_url}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define Tables for Genie Space

# COMMAND ----------

# Tables to include in the Genie Space (must be sorted alphabetically)
table_identifiers = sorted([
    f"{catalog}.{gold_schema}.gold_payment_aging",
    f"{catalog}.{gold_schema}.gold_spend_summary",
    f"{catalog}.{gold_schema}.gold_supplier_performance",
    f"{catalog}.{gold_schema}.gold_supplier_risk_factors",
    f"{catalog}.{gold_schema}.gold_three_way_match",
    f"{catalog}.{gold_schema}.supplier_compliance_status",
])

sample_questions = [
    "Which suppliers have the highest risk scores?",
    "What is our total spend by category?",
    "Which suppliers have expiring certifications?",
    "Show me suppliers with late deliveries",
    "What are the top 10 suppliers by spend?",
]

print("Tables to include:")
for t in table_identifiers:
    print(f"  - {t}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check for Existing Genie Space

# COMMAND ----------

def list_genie_spaces():
    """List existing Genie spaces"""
    try:
        headers = {"Authorization": f"Bearer {token}"}
        response = requests.get(
            f"{workspace_url}/api/2.0/genie/spaces",
            headers=headers
        )
        if response.status_code == 200:
            return response.json().get("spaces", [])
        return []
    except Exception as e:
        print(f"Error listing spaces: {e}")
        return []

existing_spaces = list_genie_spaces()
existing_space = None

for space in existing_spaces:
    if space.get("display_name") == genie_space_name:
        existing_space = space
        print(f"Found existing Genie Space: {space.get('space_id')}")
        break

if existing_space:
    print(f"Genie Space already exists with ID: {existing_space.get('space_id')}")
    dbutils.notebook.exit(f"GENIE_SPACE_ID:{existing_space.get('space_id')}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Genie Space

# COMMAND ----------

def create_genie_space(display_name, description, warehouse_id, table_identifiers, sample_questions=None):
    """Create a new Genie space using the API"""
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    # Build the request payload
    payload = {
        "display_name": display_name,
        "description": description,
        "warehouse_id": warehouse_id,
        "table_identifiers": table_identifiers,
    }

    if sample_questions:
        payload["curated_questions"] = [{"question": q} for q in sample_questions]

    response = requests.post(
        f"{workspace_url}/api/2.0/genie/spaces",
        headers=headers,
        json=payload
    )

    if response.status_code in [200, 201]:
        return response.json()
    else:
        # Try alternative API format
        print(f"First attempt failed ({response.status_code}): {response.text}")
        print("Trying alternative format...")

        # Some versions require serialized_space format
        alt_payload = {
            "serialized_space": json.dumps({
                "display_name": display_name,
                "description": description,
                "data_sources": {
                    "warehouse_id": warehouse_id,
                    "tables": [{"identifier": t} for t in table_identifiers]
                }
            })
        }

        alt_response = requests.post(
            f"{workspace_url}/api/2.0/genie/spaces",
            headers=headers,
            json=alt_payload
        )

        if alt_response.status_code in [200, 201]:
            return alt_response.json()
        else:
            raise Exception(f"Failed to create Genie Space: {alt_response.status_code} - {alt_response.text}")

# Create the space
try:
    result = create_genie_space(
        display_name=genie_space_name,
        description="Ask questions about suppliers, spend, compliance, and procurement operations using natural language",
        warehouse_id=warehouse_id,
        table_identifiers=table_identifiers,
        sample_questions=sample_questions
    )

    space_id = result.get("space_id") or result.get("id")
    print(f"Created Genie Space: {space_id}")
    print(f"Display Name: {genie_space_name}")

except Exception as e:
    print(f"Error creating Genie Space: {e}")
    print("\nGenie Space creation may require manual setup via UI.")
    print("Please create manually at: {workspace_url}/genie")
    dbutils.notebook.exit(f"MANUAL_SETUP_REQUIRED: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Output Result

# COMMAND ----------

print("\n" + "=" * 60)
print("Genie Space Setup Complete!")
print("=" * 60)
print(f"\nSpace ID: {space_id}")
print(f"Display Name: {genie_space_name}")
print(f"\nTables configured: {len(table_identifiers)}")
print(f"Sample questions: {len(sample_questions)}")
print(f"\nAccess at: {workspace_url}/genie/spaces/{space_id}")

# Return the space ID for use in app configuration
dbutils.notebook.exit(f"GENIE_SPACE_ID:{space_id}")
