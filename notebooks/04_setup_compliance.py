# Databricks notebook source
# MAGIC %md
# MAGIC # Setup Compliance Table and Sample Data
# MAGIC
# MAGIC This notebook creates the supplier compliance status table and loads sample data.
# MAGIC The table is used by the S2P Control Tower app to display compliance information.
# MAGIC
# MAGIC **Tables created:**
# MAGIC - `{catalog}.{gold_schema}.supplier_compliance_status` - Main compliance tracking table
# MAGIC - `{catalog}.{gold_schema}.v_supplier_compliance_summary` - Summary view

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog Name")
dbutils.widgets.text("gold_schema", "s2p_gold", "Gold Schema Name")
dbutils.widgets.text("bronze_schema", "s2p_bronze", "Bronze Schema Name")

catalog = dbutils.widgets.get("catalog")
gold_schema = dbutils.widgets.get("gold_schema")
bronze_schema = dbutils.widgets.get("bronze_schema")

# Use workspace default catalog if not specified
if not catalog:
    catalog = spark.sql("SELECT current_catalog()").collect()[0][0]

print(f"Setting up compliance table in: {catalog}.{gold_schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Compliance Status Table

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {catalog}.{gold_schema}.supplier_compliance_status (
    -- Primary identifiers
    compliance_id STRING COMMENT 'Unique identifier for this compliance record',
    supplier_id STRING NOT NULL COMMENT 'Supplier identifier (e.g., SUP-001)',
    supplier_name STRING COMMENT 'Supplier company name',

    -- Certification details
    certification_type STRING NOT NULL COMMENT 'Type: ISO_9001, ISO_14001, SAFETY, AUDIT',
    certificate_number STRING COMMENT 'Certificate/Report number',
    certifying_body STRING COMMENT 'Certification authority name',
    scope STRING COMMENT 'Scope of certification',

    -- Dates
    issue_date DATE COMMENT 'Date certificate was issued',
    expiry_date DATE COMMENT 'Date certificate expires',

    -- Status
    status STRING NOT NULL COMMENT 'VALID, EXPIRING_SOON (<90 days), EXPIRED, MISSING',
    days_until_expiry INT COMMENT 'Days until expiration (negative if expired)',

    -- Audit-specific fields
    audit_score DECIMAL(5,2) COMMENT 'Audit score 0-100 (for AUDIT type)',
    compliance_gaps ARRAY<STRING> COMMENT 'List of compliance findings/gaps',

    -- Source tracking
    source_document_path STRING COMMENT 'Path to source document in UC Volume',
    parsed_content STRING COMMENT 'Raw parsed content from ai_parse_document',

    -- Metadata
    parsed_at TIMESTAMP COMMENT 'When document was parsed',
    updated_at TIMESTAMP COMMENT 'Last update timestamp'
)
USING DELTA
CLUSTER BY (supplier_id)
COMMENT 'Supplier compliance document intelligence - parsed from ai_parse_document'
""")

print(f"Created table: {catalog}.{gold_schema}.supplier_compliance_status")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Summary View

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.{gold_schema}.v_supplier_compliance_summary AS
SELECT
    supplier_id,
    supplier_name,

    -- Count certifications by status
    SUM(CASE WHEN status = 'VALID' THEN 1 ELSE 0 END) AS valid_certs,
    SUM(CASE WHEN status = 'EXPIRING_SOON' THEN 1 ELSE 0 END) AS expiring_certs,
    SUM(CASE WHEN status = 'EXPIRED' THEN 1 ELSE 0 END) AS expired_certs,
    SUM(CASE WHEN status = 'MISSING' THEN 1 ELSE 0 END) AS missing_certs,

    -- Check for key certifications
    MAX(CASE WHEN certification_type = 'ISO_9001' AND status IN ('VALID', 'EXPIRING_SOON') THEN 1 ELSE 0 END) AS has_iso_9001,
    MAX(CASE WHEN certification_type = 'ISO_14001' AND status IN ('VALID', 'EXPIRING_SOON') THEN 1 ELSE 0 END) AS has_iso_14001,
    MAX(CASE WHEN certification_type = 'SAFETY' AND status IN ('VALID', 'EXPIRING_SOON') THEN 1 ELSE 0 END) AS has_safety_cert,

    -- Latest audit score
    MAX(CASE WHEN certification_type = 'AUDIT' THEN audit_score END) AS latest_audit_score,

    -- Total compliance gaps
    SUM(SIZE(COALESCE(compliance_gaps, ARRAY()))) AS total_gaps,

    -- Overall compliance score
    ROUND(
        (SUM(CASE WHEN status = 'VALID' THEN 100
                  WHEN status = 'EXPIRING_SOON' THEN 70
                  WHEN status = 'EXPIRED' THEN 0
                  ELSE 0 END) * 1.0 /
         NULLIF(COUNT(*), 0)),
        1
    ) AS compliance_score,

    -- Next expiring certification
    MIN(CASE WHEN expiry_date > CURRENT_DATE() THEN expiry_date END) AS next_expiry_date,

    MAX(updated_at) AS last_updated

FROM {catalog}.{gold_schema}.supplier_compliance_status
GROUP BY supplier_id, supplier_name
""")

print(f"Created view: {catalog}.{gold_schema}.v_supplier_compliance_summary")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Sample Compliance Data

# COMMAND ----------

# Sample compliance data for demo
sample_data = [
    # SUP-0001 - Full compliance
    ("COMP-001", "SUP-0001", "Global Supply Inc", "ISO_9001", "ISO9001-2024-001-45123", "Bureau Veritas",
     "Manufacturing of industrial components", "2024-03-15", "2027-03-15", "VALID", None, None),
    ("COMP-002", "SUP-0001", "Global Supply Inc", "ISO_14001", "ISO14001-2024-001-45124", "Bureau Veritas",
     "Environmental management in manufacturing", "2024-03-15", "2027-03-15", "VALID", None, None),
    ("COMP-003", "SUP-0001", "Global Supply Inc", "AUDIT", "AUD-2025-001-456", None,
     "Annual supplier assessment", "2025-01-20", None, "COMPLETED", 92.5, ["Minor finding: Documentation update needed"]),

    # SUP-0002 - Expiring soon
    ("COMP-004", "SUP-0002", "Premier Tech Corp", "ISO_9001", "ISO9001-2022-002-33456", "SGS International",
     "Design and production of precision parts", "2022-06-01", "2025-06-01", "EXPIRING_SOON", None, None),
    ("COMP-005", "SUP-0002", "Premier Tech Corp", "SAFETY", "SAFE-2024-002-78901", "TUV Rheinland",
     "Occupational health and safety management", "2024-08-01", "2025-08-01", "VALID", None, None),
    ("COMP-006", "SUP-0002", "Premier Tech Corp", "AUDIT", "AUD-2024-002-789", None,
     "Annual supplier assessment", "2024-11-15", None, "COMPLETED", 85.0, ["Observation: Training records incomplete", "Minor NC: Calibration schedule deviation"]),

    # SUP-0003 - Has expired cert
    ("COMP-007", "SUP-0003", "United Materials LLC", "ISO_9001", "ISO9001-2021-003-22334", "DNV GL",
     "Supply chain management services", "2021-09-01", "2024-09-01", "EXPIRED", None, None),
    ("COMP-008", "SUP-0003", "United Materials LLC", "AUDIT", "AUD-2024-003-321", None,
     "Annual supplier assessment", "2024-07-10", None, "COMPLETED", 78.0, ["Minor finding: Supplier evaluation records missing dates", "Minor NC: Corrective action response time exceeded"]),

    # SUP-0004 - Good standing
    ("COMP-009", "SUP-0004", "Atlantic Logistics Partners", "ISO_9001", "ISO9001-2023-004-55667", "Lloyds Register",
     "Distribution and logistics operations", "2023-12-01", "2026-12-01", "VALID", None, None),
    ("COMP-010", "SUP-0004", "Atlantic Logistics Partners", "ISO_14001", "ISO14001-2023-004-55668", "Lloyds Register",
     "Green logistics and transportation", "2023-12-01", "2026-12-01", "VALID", None, None),
    ("COMP-011", "SUP-0004", "Atlantic Logistics Partners", "SAFETY", "SAFE-2025-004-12345", "BSI Group",
     "Workplace safety compliance", "2025-01-15", "2026-01-15", "VALID", None, None),
    ("COMP-012", "SUP-0004", "Atlantic Logistics Partners", "AUDIT", "AUD-2025-004-111", None,
     "Annual supplier assessment", "2025-02-01", None, "COMPLETED", 96.0, []),

    # SUP-0005 - Missing safety cert
    ("COMP-013", "SUP-0005", "Central Manufacturing Group", "ISO_9001", "ISO9001-2024-005-77889", "Intertek",
     "Manufacturing of industrial components", "2024-05-01", "2027-05-01", "VALID", None, None),
    ("COMP-014", "SUP-0005", "Central Manufacturing Group", "SAFETY", None, None, None, None, None, "MISSING", None, None),
    ("COMP-015", "SUP-0005", "Central Manufacturing Group", "AUDIT", "AUD-2024-005-555", None,
     "Annual supplier assessment", "2024-09-20", None, "COMPLETED", 88.5, ["Observation: Emergency exit signage requires replacement"]),
]

# Create DataFrame
from pyspark.sql.types import StructType, StructField, StringType, DateType, DoubleType, ArrayType
from pyspark.sql import functions as F
from datetime import datetime

# Use DoubleType for audit_score (will be cast to decimal later)
schema = StructType([
    StructField("compliance_id", StringType(), False),
    StructField("supplier_id", StringType(), False),
    StructField("supplier_name", StringType(), True),
    StructField("certification_type", StringType(), False),
    StructField("certificate_number", StringType(), True),
    StructField("certifying_body", StringType(), True),
    StructField("scope", StringType(), True),
    StructField("issue_date", StringType(), True),
    StructField("expiry_date", StringType(), True),
    StructField("status", StringType(), False),
    StructField("audit_score", DoubleType(), True),
    StructField("compliance_gaps", ArrayType(StringType()), True),
])

df = spark.createDataFrame(sample_data, schema)

# Cast audit_score to decimal
df = df.withColumn("audit_score", F.col("audit_score").cast("decimal(5,2)"))

# Add computed columns
df = df.withColumn("issue_date", F.to_date(F.col("issue_date"))) \
       .withColumn("expiry_date", F.to_date(F.col("expiry_date"))) \
       .withColumn("days_until_expiry",
           F.when(F.col("expiry_date").isNotNull(),
                  F.datediff(F.col("expiry_date"), F.current_date()))
           .otherwise(None)) \
       .withColumn("source_document_path",
           F.concat(F.lit(f"/Volumes/{catalog}/{bronze_schema}/supplier_documents/"),
                    F.col("supplier_id"), F.lit("/document.pdf"))) \
       .withColumn("parsed_content", F.lit(None).cast(StringType())) \
       .withColumn("parsed_at", F.current_timestamp()) \
       .withColumn("updated_at", F.current_timestamp())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write Sample Data

# COMMAND ----------

# Use MERGE to insert/update
df.createOrReplaceTempView("sample_compliance_data")

spark.sql(f"""
MERGE INTO {catalog}.{gold_schema}.supplier_compliance_status AS target
USING sample_compliance_data AS source
ON target.compliance_id = source.compliance_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

print(f"Loaded {df.count()} compliance records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Upload Sample Compliance PDFs
# MAGIC
# MAGIC Upload pre-generated compliance PDFs from the repo to the UC Volume.
# MAGIC These PDFs are used by the app to display compliance documents.

# COMMAND ----------

import os

# Get the repo root (assuming notebook is in notebooks/ folder)
# In Databricks, we need to get files from the bundle's data folder
repo_pdf_path = "../data/compliance_documents"

# Volume path for supplier documents
volume_base = f"/Volumes/{catalog}/{bronze_schema}/supplier_documents"

# Check if the PDFs exist in the repo (they should be bundled with the deployment)
try:
    # List supplier folders
    supplier_folders = dbutils.fs.ls(f"file:{os.path.abspath(repo_pdf_path)}")
    uploaded_count = 0

    for folder in supplier_folders:
        if folder.isDir():
            supplier_id = folder.name.rstrip('/')

            # Find PDF files in the supplier folder
            pdf_files = [f for f in dbutils.fs.ls(folder.path) if f.name.endswith('.pdf')]

            if pdf_files:
                # Upload the first PDF as document.pdf
                source_path = pdf_files[0].path
                dest_path = f"{volume_base}/{supplier_id}/document.pdf"

                # Copy from local file to volume
                dbutils.fs.cp(source_path, dest_path)
                print(f"Uploaded: {supplier_id}/document.pdf")
                uploaded_count += 1

    print(f"\n✓ Uploaded {uploaded_count} compliance PDFs to {volume_base}")

except Exception as e:
    print(f"Note: Could not upload PDFs from repo: {e}")
    print("PDFs can be uploaded manually or via the app's upload feature.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Data

# COMMAND ----------

# Show summary
summary = spark.sql(f"""
SELECT
    COUNT(DISTINCT supplier_id) AS total_suppliers,
    COUNT(*) AS total_certifications,
    SUM(CASE WHEN status = 'VALID' THEN 1 ELSE 0 END) AS valid,
    SUM(CASE WHEN status = 'EXPIRING_SOON' THEN 1 ELSE 0 END) AS expiring_soon,
    SUM(CASE WHEN status = 'EXPIRED' THEN 1 ELSE 0 END) AS expired,
    SUM(CASE WHEN status = 'MISSING' THEN 1 ELSE 0 END) AS missing,
    ROUND(AVG(CASE WHEN certification_type = 'AUDIT' THEN audit_score END), 1) AS avg_audit_score
FROM {catalog}.{gold_schema}.supplier_compliance_status
""")

summary.show()

# COMMAND ----------

print("\n" + "=" * 60)
print("Compliance Setup Complete!")
print("=" * 60)
print(f"\nTable: {catalog}.{gold_schema}.supplier_compliance_status")
print(f"View: {catalog}.{gold_schema}.v_supplier_compliance_summary")
