# Databricks notebook source
# MAGIC %md
# MAGIC # Upload Sample Data to Unity Catalog Volumes
# MAGIC
# MAGIC This notebook uploads pre-generated sample parquet data to UC volumes.
# MAGIC Use this for quick setup without running the full data generation notebook.
# MAGIC
# MAGIC **Note**: The sample data files are included in the repository under `data/` directory.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog Name")
dbutils.widgets.text("bronze_schema", "s2p_bronze", "Bronze Schema Name")

catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")

# Use workspace default catalog if not specified
if not catalog:
    catalog = spark.sql("SELECT current_catalog()").collect()[0][0]

VOLUME_PATH = f"/Volumes/{catalog}/{bronze_schema}/raw_data"

print(f"Uploading sample data to: {VOLUME_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check Volume Exists

# COMMAND ----------

# Verify volume exists
try:
    dbutils.fs.ls(VOLUME_PATH)
    print(f"Volume exists: {VOLUME_PATH}")
except Exception as e:
    print(f"Volume not found. Creating volume...")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{bronze_schema}.raw_data")
    print(f"Volume created: {catalog}.{bronze_schema}.raw_data")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Upload Sample Data
# MAGIC
# MAGIC The sample data is bundled with this project. We read from the local workspace path
# MAGIC and write to the UC volume.

# COMMAND ----------

import os

# Get the notebook's directory path
notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
workspace_path = "/Workspace" + "/".join(notebook_path.rsplit("/", 1)[:-1])

# Sample data should be in the parent directory under 'data/'
# When deployed via DAB, files are in the source_code_path location
sample_data_paths = [
    f"{workspace_path}/../data",  # Relative to notebooks folder
    "/Workspace/Users/shared/s2p_sample_data",  # Fallback shared location
]

sample_data_base = None
for path in sample_data_paths:
    try:
        dbutils.fs.ls(path.replace("/Workspace", ""))
        sample_data_base = path
        break
    except:
        continue

if not sample_data_base:
    print("Sample data not found in workspace. Falling back to data generation...")
    dbutils.notebook.run("02_generate_synthetic_data", 600, {"catalog": catalog, "bronze_schema": bronze_schema})
    dbutils.notebook.exit("Used data generation as fallback")

print(f"Sample data found at: {sample_data_base}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Copy Each Dataset

# COMMAND ----------

datasets = ["suppliers", "contracts", "purchase_orders", "goods_receipts", "invoices", "payments"]

for dataset in datasets:
    source_path = f"{sample_data_base}/{dataset}"
    target_path = f"{VOLUME_PATH}/{dataset}"

    print(f"Copying {dataset}...")

    try:
        # Read from workspace and write to volume
        df = spark.read.parquet(source_path.replace("/Workspace", ""))
        df.write.mode("overwrite").parquet(target_path)
        print(f"  Written {df.count():,} rows to {target_path}")
    except Exception as e:
        print(f"  Error copying {dataset}: {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Upload

# COMMAND ----------

print("\n" + "=" * 60)
print("Sample Data Upload Complete!")
print("=" * 60)
print(f"\nData written to: {VOLUME_PATH}/")
print("\nVerifying row counts:")
for dataset in datasets:
    try:
        count = spark.read.parquet(f"{VOLUME_PATH}/{dataset}").count()
        print(f"  {dataset}: {count:,} rows")
    except Exception as e:
        print(f"  {dataset}: ERROR - {e}")
