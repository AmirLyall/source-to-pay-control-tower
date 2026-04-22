# Databricks notebook source
# MAGIC %md
# MAGIC # Batch Score Suppliers with ML Model
# MAGIC This notebook scores all suppliers using the ML model endpoint and stores results in a Delta table.

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, ArrayType, TimestampType
import json
import os
from datetime import datetime

# COMMAND ----------

# Configuration
CATALOG = spark.conf.get("catalog", "classic_stable_yjf2bi_catalog")
GOLD_SCHEMA = spark.conf.get("gold_schema", "s2p_gold")
MODEL_ENDPOINT = "supplier-risk-scorer"

# Tables
SOURCE_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.gold_supplier_risk_factors"
TARGET_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.gold_ml_risk_scores"

# Get workspace host from Spark config (available in Databricks runtime)
WORKSPACE_HOST = spark.conf.get("spark.databricks.workspaceUrl", None)
if WORKSPACE_HOST and not WORKSPACE_HOST.startswith("http"):
    WORKSPACE_HOST = f"https://{WORKSPACE_HOST}"

print(f"Source: {SOURCE_TABLE}")
print(f"Target: {TARGET_TABLE}")
print(f"Workspace: {WORKSPACE_HOST}")

# COMMAND ----------

# Read supplier data with metrics needed for ML model
suppliers_df = spark.sql(f"""
    SELECT
        supplier_id,
        supplier_name,
        category,
        region,
        current_risk_tier,
        COALESCE(on_time_delivery_pct, 95.0) as on_time_delivery_pct,
        COALESCE(master_quality_score, 90.0) as quality_score,
        COALESCE(invoice_accuracy_pct, 95.0) as invoice_accuracy_pct,
        30 as payment_terms_days,  -- Default payment terms
        COALESCE(invoice_match_rate, 95.0) as contract_compliance_pct
    FROM {SOURCE_TABLE}
""")

supplier_count = suppliers_df.count()
print(f"Scoring {supplier_count} suppliers...")

# COMMAND ----------

# Collect to driver for API calls (small dataset)
suppliers = suppliers_df.collect()

# Initialize workspace client with runtime context
# In Databricks jobs, we need to pass the host explicitly
w = WorkspaceClient(host=WORKSPACE_HOST) if WORKSPACE_HOST else WorkspaceClient()

# Score all suppliers
scored_results = []
batch_size = 10
errors = []

for i, supplier in enumerate(suppliers):
    try:
        # Prepare input for model
        model_input = {
            "supplier_id": supplier["supplier_id"],
            "on_time_delivery_pct": float(supplier["on_time_delivery_pct"]),
            "quality_score": float(supplier["quality_score"]),
            "invoice_accuracy_pct": float(supplier["invoice_accuracy_pct"]),
            "payment_terms_days": int(supplier["payment_terms_days"]),
            "contract_compliance_pct": float(supplier["contract_compliance_pct"])
        }

        # Call model endpoint
        response = w.serving_endpoints.query(
            name=MODEL_ENDPOINT,
            dataframe_records=[model_input]
        )

        pred = response.predictions[0] if response.predictions else {}

        scored_results.append({
            "supplier_id": supplier["supplier_id"],
            "supplier_name": supplier["supplier_name"],
            "category": supplier["category"],
            "region": supplier["region"],
            "ml_risk_score": float(pred.get("risk_score", 50)),
            "ml_risk_tier": pred.get("risk_tier", "Unknown"),
            "ml_risk_factors": json.dumps(pred.get("risk_factors", [])),
            "ml_confidence": float(pred.get("confidence", 0)),
            "on_time_delivery_pct": float(supplier["on_time_delivery_pct"]),
            "quality_score": float(supplier["quality_score"]),
            "invoice_accuracy_pct": float(supplier["invoice_accuracy_pct"]),
            "contract_compliance_pct": float(supplier["contract_compliance_pct"]),
            "scored_at": datetime.now()
        })

        if (i + 1) % 10 == 0:
            print(f"Scored {i + 1}/{supplier_count} suppliers...")

    except Exception as e:
        errors.append(f"Error scoring {supplier['supplier_id']}: {str(e)}")
        # Add with default values on error
        scored_results.append({
            "supplier_id": supplier["supplier_id"],
            "supplier_name": supplier["supplier_name"],
            "category": supplier["category"],
            "region": supplier["region"],
            "ml_risk_score": 50.0,
            "ml_risk_tier": "Unknown",
            "ml_risk_factors": "[]",
            "ml_confidence": 0.0,
            "on_time_delivery_pct": float(supplier["on_time_delivery_pct"]),
            "quality_score": float(supplier["quality_score"]),
            "invoice_accuracy_pct": float(supplier["invoice_accuracy_pct"]),
            "contract_compliance_pct": float(supplier["contract_compliance_pct"]),
            "scored_at": datetime.now()
        })

print(f"\nCompleted scoring {len(scored_results)} suppliers")
if errors:
    print(f"Errors: {len(errors)}")
    for e in errors[:5]:
        print(f"  - {e}")

# COMMAND ----------

# Create DataFrame with results
schema = StructType([
    StructField("supplier_id", StringType(), False),
    StructField("supplier_name", StringType(), True),
    StructField("category", StringType(), True),
    StructField("region", StringType(), True),
    StructField("ml_risk_score", DoubleType(), True),
    StructField("ml_risk_tier", StringType(), True),
    StructField("ml_risk_factors", StringType(), True),
    StructField("ml_confidence", DoubleType(), True),
    StructField("on_time_delivery_pct", DoubleType(), True),
    StructField("quality_score", DoubleType(), True),
    StructField("invoice_accuracy_pct", DoubleType(), True),
    StructField("contract_compliance_pct", DoubleType(), True),
    StructField("scored_at", TimestampType(), True)
])

scores_df = spark.createDataFrame(scored_results, schema)

# Show sample
display(scores_df.orderBy(F.desc("ml_risk_score")).limit(10))

# COMMAND ----------

# Write to Delta table (overwrite for full refresh)
scores_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(TARGET_TABLE)

print(f"\nWrote {scores_df.count()} records to {TARGET_TABLE}")

# COMMAND ----------

# Verify the table
spark.sql(f"""
    SELECT ml_risk_tier, COUNT(*) as count,
           ROUND(AVG(ml_risk_score), 1) as avg_score,
           ROUND(MIN(ml_risk_score), 1) as min_score,
           ROUND(MAX(ml_risk_score), 1) as max_score
    FROM {TARGET_TABLE}
    GROUP BY ml_risk_tier
    ORDER BY avg_score DESC
""").display()
