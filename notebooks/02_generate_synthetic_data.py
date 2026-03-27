# Databricks notebook source
# MAGIC %md
# MAGIC # Generate Synthetic S2P Data
# MAGIC
# MAGIC This notebook generates synthetic Source-to-Pay (S2P) data for the S2P Control Tower demo.
# MAGIC Uses built-in Spark functions to avoid Python version issues with serverless.
# MAGIC
# MAGIC **Data entities generated:**
# MAGIC - Suppliers (50) - with performance metrics
# MAGIC - Contracts (100) - with auto-renewal flags
# MAGIC - Purchase Orders (5,000) - with line item details
# MAGIC - Goods Receipts (~4,500) - with quality checks
# MAGIC - Invoices (10,000) - with match status
# MAGIC - Payments (~3,400) - with early pay discounts

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

# Get parameters from job or use defaults
dbutils.widgets.text("catalog", "", "Catalog Name")
dbutils.widgets.text("bronze_schema", "s2p_bronze", "Bronze Schema Name")

catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")

# Use workspace default catalog if not specified
if not catalog:
    catalog = spark.sql("SELECT current_catalog()").collect()[0][0]

VOLUME_PATH = f"/Volumes/{catalog}/{bronze_schema}/raw_data"

print(f"Generating S2P data for: {catalog}.{bronze_schema}")
print(f"Output path: {VOLUME_PATH}")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reference Data Arrays

# COMMAND ----------

# Reference data arrays for random selection
SUPPLIER_CATEGORIES = ["Raw Materials", "Packaging", "Logistics", "IT Services",
                       "Professional Services", "Facilities", "Marketing", "Equipment"]
REGIONS = ["North America", "Europe", "Asia Pacific", "Latin America"]
PAYMENT_TERMS = ["Net 15", "Net 30", "Net 45", "Net 60", "Net 90", "2/10 Net 30"]
PO_STATUSES = ["Open", "Partially Received", "Fully Received", "Closed", "Cancelled"]
INVOICE_STATUSES = ["Pending", "Approved", "Paid", "Disputed", "Cancelled"]
BUSINESS_UNITS = ["Manufacturing", "R&D", "Marketing", "Operations", "Corporate"]
ITEM_DESCRIPTIONS = [
    "Office Supplies", "Raw Materials - Tobacco Leaf", "Packaging Materials",
    "IT Equipment", "Consulting Services", "Logistics Services",
    "Marketing Materials", "Facility Maintenance", "Lab Equipment",
    "Safety Equipment", "Chemicals", "Machinery Parts"
]
COMPANY_SUFFIXES = ["Inc", "LLC", "Corp", "Ltd", "Group", "Holdings", "Industries", "Solutions"]
COMPANY_PREFIXES = ["Global", "Premier", "Advanced", "United", "National", "Pacific", "Atlantic", "Central"]
COMPANY_WORDS = ["Supply", "Tech", "Materials", "Logistics", "Services", "Manufacturing", "Partners", "Resources"]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Suppliers
# MAGIC
# MAGIC Includes performance metrics required by pipeline:
# MAGIC - on_time_delivery_pct
# MAGIC - quality_score
# MAGIC - invoice_accuracy_pct
# MAGIC - is_active
# MAGIC - onboarded_date
# MAGIC - address

# COMMAND ----------

def generate_suppliers(num_suppliers=50):
    """Generate supplier master data using Spark built-in functions"""
    print(f"Generating {num_suppliers} suppliers...")

    # Create arrays for random selection
    categories = F.array(*[F.lit(c) for c in SUPPLIER_CATEGORIES])
    regions = F.array(*[F.lit(r) for r in REGIONS])
    terms = F.array(*[F.lit(t) for t in PAYMENT_TERMS])
    prefixes = F.array(*[F.lit(p) for p in COMPANY_PREFIXES])
    words = F.array(*[F.lit(w) for w in COMPANY_WORDS])
    suffixes = F.array(*[F.lit(s) for s in COMPANY_SUFFIXES])

    df = (
        spark.range(0, num_suppliers, numPartitions=4)
        .select(
            F.concat(F.lit("SUP-"), F.lpad(F.col("id").cast("string"), 4, "0")).alias("supplier_id"),
            # Generate company name from combinations
            F.concat_ws(" ",
                F.element_at(F.shuffle(prefixes), 1),
                F.element_at(F.shuffle(words), 1),
                F.element_at(F.shuffle(suffixes), 1)
            ).alias("supplier_name"),
            F.element_at(F.shuffle(categories), 1).alias("category"),
            F.element_at(F.shuffle(regions), 1).alias("region"),
            F.element_at(F.shuffle(terms), 1).alias("payment_terms"),
            # Risk tier distribution
            F.when(F.rand() < 0.6, "Low")
             .when(F.rand() < 0.85, "Medium")
             .otherwise("High").alias("risk_tier"),
            # Performance metrics (REQUIRED by pipeline silver layer)
            F.round(F.rand() * 30 + 70, 1).alias("on_time_delivery_pct"),
            F.round(F.rand() * 25 + 75, 1).alias("quality_score"),
            F.round(F.rand() * 20 + 80, 1).alias("invoice_accuracy_pct"),
            F.when(F.rand() < 0.9, True).otherwise(False).alias("is_active"),
            F.date_sub(F.current_date(), (F.rand() * 1000 + 365).cast("int")).alias("onboarded_date"),
        )
        .withColumn("contact_email",
            F.concat(F.lower(F.regexp_replace(F.col("supplier_name"), " ", ".")), F.lit("@supplier.com")))
        .withColumn("address",
            F.concat(
                (F.rand() * 9000 + 100).cast("int").cast("string"), F.lit(" Business Park Dr, Suite "),
                (F.rand() * 500 + 100).cast("int").cast("string")
            ))
    )

    df.write.mode("overwrite").parquet(f"{VOLUME_PATH}/suppliers")
    print(f"  Written {df.count()} suppliers to {VOLUME_PATH}/suppliers")
    return df

suppliers_df = generate_suppliers(num_suppliers=50)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Contracts

# COMMAND ----------

def generate_contracts(suppliers_df, num_contracts=100):
    """Generate supplier contracts"""
    print(f"Generating {num_contracts} contracts...")

    supplier_ids = [row.supplier_id for row in suppliers_df.select("supplier_id").collect()]
    supplier_array = F.array(*[F.lit(s) for s in supplier_ids])

    df = (
        spark.range(0, num_contracts, numPartitions=4)
        .select(
            F.concat(F.lit("CTR-"), F.lpad(F.col("id").cast("string"), 5, "0")).alias("contract_id"),
            F.element_at(F.shuffle(supplier_array), 1).alias("supplier_id"),
            F.date_sub(F.current_date(), (F.rand() * 365 + 30).cast("int")).alias("start_date"),
        )
        .withColumn("end_date", F.date_add(F.col("start_date"), (F.rand() * 730 + 365).cast("int")))
        .withColumn("contract_value", F.round(F.rand() * 4500000 + 500000, 2))
        .withColumn("contract_type",
            F.when(F.rand() < 0.4, "Master Agreement")
             .when(F.rand() < 0.7, "Framework Agreement")
             .otherwise("Spot Purchase"))
        .withColumn("status",
            F.when(F.col("end_date") < F.current_date(), "Expired")
             .when(F.col("start_date") > F.current_date(), "Pending")
             .otherwise("Active"))
        .withColumn("auto_renewal", F.when(F.rand() < 0.6, True).otherwise(False))
    )

    df.write.mode("overwrite").parquet(f"{VOLUME_PATH}/contracts")
    print(f"  Written {df.count()} contracts to {VOLUME_PATH}/contracts")
    return df

contracts_df = generate_contracts(suppliers_df, num_contracts=100)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Purchase Orders
# MAGIC
# MAGIC Includes all fields required by pipeline:
# MAGIC - description, quantity, unit_price, line_amount, tax_amount
# MAGIC - expected_delivery_date, cost_center, requester, approver, business_unit

# COMMAND ----------

def generate_purchase_orders(suppliers_df, num_pos=5000):
    """Generate purchase orders"""
    print(f"Generating {num_pos} purchase orders...")

    supplier_ids = [row.supplier_id for row in suppliers_df.select("supplier_id").collect()]
    supplier_array = F.array(*[F.lit(s) for s in supplier_ids])
    status_array = F.array(*[F.lit(s) for s in PO_STATUSES])
    items_array = F.array(*[F.lit(i) for i in ITEM_DESCRIPTIONS])
    bu_array = F.array(*[F.lit(b) for b in BUSINESS_UNITS])

    df = (
        spark.range(0, num_pos, numPartitions=16)
        .select(
            F.concat(F.lit("PO-"), F.lpad(F.col("id").cast("string"), 7, "0")).alias("po_id"),
            F.element_at(F.shuffle(supplier_array), 1).alias("supplier_id"),
            F.date_sub(F.current_date(), (F.rand() * 365).cast("int")).alias("po_date"),
            F.element_at(F.shuffle(items_array), 1).alias("description"),
            (F.rand() * 95 + 5).cast("int").alias("quantity"),
            F.round(F.rand() * 9900 + 100, 2).alias("unit_price"),
        )
        .withColumn("line_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn("tax_amount", F.round(F.col("line_amount") * 0.08, 2))
        .withColumn("total_amount", F.round(F.col("line_amount") + F.col("tax_amount"), 2))
        .withColumn("expected_delivery_date", F.date_add(F.col("po_date"), (F.rand() * 30 + 7).cast("int")))
        .withColumn("status", F.element_at(F.shuffle(status_array), 1))
        .withColumn("cost_center", F.concat(F.lit("CC-"), (F.rand() * 20 + 100).cast("int").cast("string")))
        .withColumn("requester", F.concat(F.lit("EMP-"), (F.rand() * 500 + 1000).cast("int").cast("string")))
        .withColumn("approver", F.concat(F.lit("EMP-"), (F.rand() * 50 + 100).cast("int").cast("string")))
        .withColumn("business_unit", F.element_at(F.shuffle(bu_array), 1))
    )

    df.write.mode("overwrite").parquet(f"{VOLUME_PATH}/purchase_orders")
    print(f"  Written {df.count()} purchase orders to {VOLUME_PATH}/purchase_orders")
    return df

pos_df = generate_purchase_orders(suppliers_df, num_pos=5000)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Goods Receipts
# MAGIC
# MAGIC Includes all fields required by pipeline:
# MAGIC - supplier_id, ordered_qty, received_qty
# MAGIC - quality_check_passed, quality_score
# MAGIC - warehouse_location, received_by

# COMMAND ----------

def generate_goods_receipts(pos_df):
    """Generate goods receipts for POs"""
    print("Generating goods receipts...")

    warehouse_array = F.array(F.lit("WH-A"), F.lit("WH-B"), F.lit("WH-C"))

    gr_df = (
        pos_df
        .filter(F.col("status") != "Cancelled")
        .filter(F.rand() < 0.9)
        .select(
            F.concat(F.lit("GR-"), F.substring(F.col("po_id"), 4, 7)).alias("gr_id"),
            F.col("po_id"),
            F.col("supplier_id"),
            F.col("quantity").alias("ordered_qty"),
            F.col("expected_delivery_date"),
        )
        .withColumn("received_qty",
            F.when(F.rand() < 0.85, F.col("ordered_qty"))
             .otherwise((F.col("ordered_qty") * (F.rand() * 0.2 + 0.8)).cast("int")))
        .withColumn("receipt_date",
            F.date_add(F.col("expected_delivery_date"), (F.rand() * 10 - 3).cast("int")))
        .withColumn("quality_check_passed", F.when(F.rand() < 0.92, True).otherwise(False))
        .withColumn("quality_score", (F.rand() * 30 + 70).cast("int"))
        .withColumn("warehouse_location", F.element_at(F.shuffle(warehouse_array), 1))
        .withColumn("received_by", F.concat(F.lit("EMP-"), (F.rand() * 100 + 200).cast("int").cast("string")))
    )

    gr_df.write.mode("overwrite").parquet(f"{VOLUME_PATH}/goods_receipts")
    print(f"  Written {gr_df.count()} goods receipts to {VOLUME_PATH}/goods_receipts")
    return gr_df

gr_df = generate_goods_receipts(pos_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Invoices
# MAGIC
# MAGIC Includes all fields required by pipeline:
# MAGIC - match_status, payment_priority, submitted_by

# COMMAND ----------

def generate_invoices(pos_df, num_invoices=10000):
    """Generate invoices linked to POs"""
    print(f"Generating {num_invoices} invoices...")

    po_data = pos_df.select("po_id", "supplier_id", "total_amount", "po_date").collect()
    po_ids = F.array(*[F.lit(p.po_id) for p in po_data])
    status_array = F.array(*[F.lit(s) for s in INVOICE_STATUSES])

    # Create base invoices
    base_df = (
        spark.range(0, num_invoices, numPartitions=16)
        .select(
            F.concat(F.lit("INV-"), F.lpad(F.col("id").cast("string"), 8, "0")).alias("invoice_id"),
            F.element_at(F.shuffle(po_ids), 1).alias("po_id"),
        )
    )

    # Create PO lookup dataframe
    po_df = spark.createDataFrame(
        [(p.po_id, p.supplier_id, float(p.total_amount), p.po_date) for p in po_data],
        ["po_id", "supplier_id", "po_amount", "po_date"]
    )

    df = (
        base_df.join(po_df, "po_id")
        .withColumn("invoice_date", F.date_add(F.col("po_date"), (F.rand() * 45 + 15).cast("int")))
        .withColumn("invoice_amount",
            F.when(F.rand() < 0.88, F.col("po_amount"))
             .otherwise(F.round(F.col("po_amount") * (F.rand() * 0.1 + 0.95), 2)))
        .withColumn("due_date", F.date_add(F.col("invoice_date"), 30))
        .withColumn("status", F.element_at(F.shuffle(status_array), 1))
        .withColumn("match_status",
            F.when(F.abs(F.col("invoice_amount") - F.col("po_amount")) < 1, "Matched")
             .when(F.col("invoice_amount") > F.col("po_amount"), "Price Variance")
             .otherwise("Quantity Variance"))
        .withColumn("payment_priority",
            F.when(F.rand() < 0.1, "Urgent")
             .when(F.rand() < 0.3, "High")
             .otherwise("Normal"))
        .withColumn("submitted_by", F.concat(F.lit("EMP-"), (F.rand() * 50 + 300).cast("int").cast("string")))
        .drop("po_amount", "po_date")
    )

    df.write.mode("overwrite").parquet(f"{VOLUME_PATH}/invoices")
    print(f"  Written {df.count()} invoices to {VOLUME_PATH}/invoices")
    return df

invoices_df = generate_invoices(pos_df, num_invoices=10000)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generate Payments
# MAGIC
# MAGIC Includes all fields required by pipeline:
# MAGIC - supplier_id, due_date, days_to_payment
# MAGIC - payment_status, early_pay_discount, final_amount, bank_reference

# COMMAND ----------

def generate_payments(invoices_df):
    """Generate payments for invoices"""
    print("Generating payments...")

    payments_df = (
        invoices_df
        .filter(F.col("status").isin(["Paid", "Approved"]))
        .filter(F.rand() < 0.85)
        .select(
            F.concat(F.lit("PAY-"), F.substring(F.col("invoice_id"), 5, 8)).alias("payment_id"),
            F.col("invoice_id"),
            F.col("supplier_id"),
            F.col("invoice_amount").alias("payment_amount"),
            F.col("due_date"),
        )
        .withColumn("payment_date",
            F.date_add(F.col("due_date"), (F.rand() * 20 - 5).cast("int")))
        .withColumn("days_to_payment", F.datediff(F.col("payment_date"), F.col("due_date")))
        .withColumn("payment_status",
            F.when(F.col("days_to_payment") <= 0, "On Time")
             .when(F.col("days_to_payment") <= 7, "Slightly Late")
             .otherwise("Late"))
        .withColumn("payment_method",
            F.when(F.rand() < 0.6, "ACH")
             .when(F.rand() < 0.85, "Wire Transfer")
             .otherwise("Check"))
        .withColumn("early_pay_discount",
            F.when(F.col("days_to_payment") < -10, F.round(F.col("payment_amount") * 0.02, 2))
             .otherwise(F.lit(0.0)))
        .withColumn("final_amount", F.round(F.col("payment_amount") - F.col("early_pay_discount"), 2))
        .withColumn("bank_reference", F.concat(F.lit("REF-"), (F.rand() * 9000000 + 1000000).cast("int").cast("string")))
    )

    payments_df.write.mode("overwrite").parquet(f"{VOLUME_PATH}/payments")
    print(f"  Written {payments_df.count()} payments to {VOLUME_PATH}/payments")
    return payments_df

payments_df = generate_payments(invoices_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("\n" + "=" * 60)
print("Data Generation Complete!")
print("=" * 60)
print(f"\nData written to: {VOLUME_PATH}/")
print("\nVerifying row counts:")
for table in ["suppliers", "contracts", "purchase_orders", "goods_receipts", "invoices", "payments"]:
    count = spark.read.parquet(f"{VOLUME_PATH}/{table}").count()
    print(f"  {table}: {count:,} rows")

print(f"\nNext steps:")
print(f"  1. Run the Lakeflow pipeline to transform bronze -> silver -> gold")
print(f"  2. Pipeline will create all tables in {catalog}")
