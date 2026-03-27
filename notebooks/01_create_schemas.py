# Databricks notebook source
# MAGIC %md
# MAGIC # Create Unity Catalog Schemas and Volumes
# MAGIC This notebook creates the required schemas and volumes for S2P Control Tower

# COMMAND ----------

# Get parameters
catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")
silver_schema = dbutils.widgets.get("silver_schema")
gold_schema = dbutils.widgets.get("gold_schema")
operational_schema = dbutils.widgets.get("operational_schema")

print(f"Setting up schemas in catalog: {catalog}")

# COMMAND ----------

# Create schemas
schemas = [bronze_schema, silver_schema, gold_schema, operational_schema]

for schema in schemas:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
    print(f"Created schema: {catalog}.{schema}")

# COMMAND ----------

# Create volumes in bronze schema
volumes = ["raw_data", "supplier_documents"]

for volume in volumes:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{bronze_schema}.{volume}")
    print(f"Created volume: {catalog}.{bronze_schema}.{volume}")

# COMMAND ----------

print("Schema and volume setup complete!")
