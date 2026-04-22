-- Databricks notebook source
-- S2P ETL Pipeline - Bronze/Silver/Gold layers for Source-to-Pay analytics
-- Catalog: Uses pipeline configuration ${catalog}

-- ============================================================
-- BRONZE LAYER - Raw data ingestion from volumes
-- ============================================================

CREATE OR REFRESH STREAMING TABLE bronze_suppliers
COMMENT "Raw supplier master data"
AS SELECT * FROM STREAM read_files(
  '/Volumes/${catalog}/${bronze_schema}/raw_data/suppliers',
  format => 'parquet'
);

CREATE OR REFRESH STREAMING TABLE bronze_contracts
COMMENT "Raw supplier contracts"
AS SELECT * FROM STREAM read_files(
  '/Volumes/${catalog}/${bronze_schema}/raw_data/contracts',
  format => 'parquet'
);

CREATE OR REFRESH STREAMING TABLE bronze_purchase_orders
COMMENT "Raw purchase order data"
AS SELECT * FROM STREAM read_files(
  '/Volumes/${catalog}/${bronze_schema}/raw_data/purchase_orders',
  format => 'parquet'
);

CREATE OR REFRESH STREAMING TABLE bronze_goods_receipts
COMMENT "Raw goods receipt data"
AS SELECT * FROM STREAM read_files(
  '/Volumes/${catalog}/${bronze_schema}/raw_data/goods_receipts',
  format => 'parquet'
);

CREATE OR REFRESH STREAMING TABLE bronze_invoices
COMMENT "Raw invoice data"
AS SELECT * FROM STREAM read_files(
  '/Volumes/${catalog}/${bronze_schema}/raw_data/invoices',
  format => 'parquet'
);

CREATE OR REFRESH STREAMING TABLE bronze_payments
COMMENT "Raw payment data"
AS SELECT * FROM STREAM read_files(
  '/Volumes/${catalog}/${bronze_schema}/raw_data/payments',
  format => 'parquet'
);


-- ============================================================
-- SILVER LAYER - Cleaned and validated data
-- ============================================================

CREATE OR REFRESH MATERIALIZED VIEW silver_suppliers
COMMENT "Cleaned supplier master with validated fields"
AS SELECT
  supplier_id,
  supplier_name,
  category,
  region,
  payment_terms,
  risk_tier,
  ROUND(on_time_delivery_pct, 1) AS on_time_delivery_pct,
  ROUND(quality_score, 1) AS quality_score,
  ROUND(invoice_accuracy_pct, 1) AS invoice_accuracy_pct,
  is_active,
  onboarded_date,
  contact_email,
  address,
  current_timestamp() AS processed_at
FROM LIVE.bronze_suppliers
WHERE supplier_id IS NOT NULL;

CREATE OR REFRESH MATERIALIZED VIEW silver_contracts
COMMENT "Cleaned contracts with status validation"
AS SELECT
  contract_id,
  supplier_id,
  start_date,
  end_date,
  ROUND(contract_value, 2) AS contract_value,
  contract_type,
  CASE
    WHEN end_date < current_date() THEN 'Expired'
    WHEN start_date > current_date() THEN 'Pending'
    ELSE 'Active'
  END AS status,
  auto_renewal,
  DATEDIFF(end_date, start_date) AS contract_duration_days,
  current_timestamp() AS processed_at
FROM LIVE.bronze_contracts
WHERE contract_id IS NOT NULL;

CREATE OR REFRESH MATERIALIZED VIEW silver_purchase_orders
COMMENT "Cleaned purchase orders with enriched fields"
AS SELECT
  po_id,
  supplier_id,
  po_date,
  description,
  quantity,
  ROUND(unit_price, 2) AS unit_price,
  ROUND(line_amount, 2) AS line_amount,
  ROUND(tax_amount, 2) AS tax_amount,
  ROUND(total_amount, 2) AS total_amount,
  expected_delivery_date,
  status,
  cost_center,
  requester,
  approver,
  business_unit,
  YEAR(po_date) AS po_year,
  MONTH(po_date) AS po_month,
  QUARTER(po_date) AS po_quarter,
  current_timestamp() AS processed_at
FROM LIVE.bronze_purchase_orders
WHERE po_id IS NOT NULL AND total_amount > 0;

CREATE OR REFRESH MATERIALIZED VIEW silver_goods_receipts
COMMENT "Cleaned goods receipts with variance calculation"
AS SELECT
  gr_id,
  po_id,
  supplier_id,
  ordered_qty,
  received_qty,
  receipt_date,
  quality_check_passed,
  quality_score,
  warehouse_location,
  received_by,
  ordered_qty - received_qty AS quantity_variance,
  ROUND((received_qty * 100.0 / NULLIF(ordered_qty, 0)), 1) AS fulfillment_rate,
  current_timestamp() AS processed_at
FROM LIVE.bronze_goods_receipts
WHERE gr_id IS NOT NULL;

CREATE OR REFRESH MATERIALIZED VIEW silver_invoices
COMMENT "Cleaned invoices with validation"
AS SELECT
  invoice_id,
  po_id,
  supplier_id,
  invoice_date,
  ROUND(invoice_amount, 2) AS invoice_amount,
  due_date,
  status,
  match_status,
  payment_priority,
  submitted_by,
  YEAR(invoice_date) AS invoice_year,
  MONTH(invoice_date) AS invoice_month,
  DATEDIFF(due_date, invoice_date) AS payment_terms_days,
  current_timestamp() AS processed_at
FROM LIVE.bronze_invoices
WHERE invoice_id IS NOT NULL AND invoice_amount > 0;

CREATE OR REFRESH MATERIALIZED VIEW silver_payments
COMMENT "Cleaned payments with timing analysis"
AS SELECT
  payment_id,
  invoice_id,
  supplier_id,
  ROUND(payment_amount, 2) AS payment_amount,
  due_date,
  payment_date,
  days_to_payment,
  payment_status,
  payment_method,
  ROUND(early_pay_discount, 2) AS early_pay_discount,
  ROUND(final_amount, 2) AS final_amount,
  bank_reference,
  YEAR(payment_date) AS payment_year,
  MONTH(payment_date) AS payment_month,
  current_timestamp() AS processed_at
FROM LIVE.bronze_payments
WHERE payment_id IS NOT NULL;


-- ============================================================
-- GOLD LAYER - Aggregated analytics tables
-- ============================================================

CREATE OR REFRESH MATERIALIZED VIEW gold_spend_summary
COMMENT "Aggregated spend by category, supplier, business unit, and time period"
AS SELECT
  po.business_unit,
  s.category AS supplier_category,
  s.supplier_id,
  s.supplier_name,
  s.region,
  po.po_year,
  po.po_quarter,
  COUNT(DISTINCT po.po_id) AS po_count,
  ROUND(SUM(po.total_amount), 2) AS total_spend,
  ROUND(AVG(po.total_amount), 2) AS avg_po_value,
  ROUND(MIN(po.total_amount), 2) AS min_po_value,
  ROUND(MAX(po.total_amount), 2) AS max_po_value,
  current_timestamp() AS calculated_at
FROM LIVE.silver_purchase_orders po
JOIN LIVE.silver_suppliers s ON po.supplier_id = s.supplier_id
WHERE po.status != 'Cancelled'
GROUP BY
  po.business_unit, s.category, s.supplier_id, s.supplier_name,
  s.region, po.po_year, po.po_quarter;

CREATE OR REFRESH MATERIALIZED VIEW gold_supplier_performance
COMMENT "Supplier performance scorecard with KPIs"
AS SELECT
  s.supplier_id,
  s.supplier_name,
  s.category,
  s.region,
  s.risk_tier,
  s.payment_terms,
  s.is_active,
  -- Delivery performance
  COUNT(DISTINCT gr.gr_id) AS total_receipts,
  ROUND(AVG(gr.fulfillment_rate), 1) AS avg_fulfillment_rate,
  ROUND(AVG(gr.quality_score), 1) AS avg_quality_score,
  SUM(CASE WHEN gr.quality_check_passed THEN 1 ELSE 0 END) AS passed_quality_checks,
  -- Invoice performance
  COUNT(DISTINCT i.invoice_id) AS total_invoices,
  COUNT(DISTINCT CASE WHEN i.match_status = 'Matched' THEN i.invoice_id END) AS matched_invoices,
  ROUND(COUNT(DISTINCT CASE WHEN i.match_status = 'Matched' THEN i.invoice_id END) * 100.0 /
        NULLIF(COUNT(DISTINCT i.invoice_id), 0), 1) AS invoice_match_rate,
  -- Payment performance
  COUNT(DISTINCT p.payment_id) AS total_payments,
  ROUND(SUM(p.final_amount), 2) AS total_paid,
  ROUND(AVG(p.days_to_payment), 1) AS avg_days_to_payment,
  SUM(CASE WHEN p.payment_status = 'On Time' THEN 1 ELSE 0 END) AS on_time_payments,
  -- Calculated scores
  ROUND(
    (COALESCE(AVG(gr.fulfillment_rate), 0) * 0.3 +
     COALESCE(AVG(gr.quality_score), 0) * 0.3 +
     COALESCE(COUNT(DISTINCT CASE WHEN i.match_status = 'Matched' THEN i.invoice_id END) * 100.0 /
              NULLIF(COUNT(DISTINCT i.invoice_id), 0), 0) * 0.4), 1
  ) AS composite_score,
  current_timestamp() AS calculated_at
FROM LIVE.silver_suppliers s
LEFT JOIN LIVE.silver_goods_receipts gr ON s.supplier_id = gr.supplier_id
LEFT JOIN LIVE.silver_invoices i ON s.supplier_id = i.supplier_id
LEFT JOIN LIVE.silver_payments p ON s.supplier_id = p.supplier_id
GROUP BY
  s.supplier_id, s.supplier_name, s.category, s.region,
  s.risk_tier, s.payment_terms, s.is_active;

CREATE OR REFRESH MATERIALIZED VIEW gold_three_way_match
COMMENT "PO-GR-Invoice three-way match analysis"
AS SELECT
  po.po_id,
  po.supplier_id,
  s.supplier_name,
  po.po_date,
  po.total_amount AS po_amount,
  gr.gr_id,
  gr.receipt_date,
  gr.received_qty,
  gr.ordered_qty AS gr_ordered_qty,
  gr.fulfillment_rate,
  i.invoice_id,
  i.invoice_date,
  i.invoice_amount,
  i.match_status,
  -- Match analysis
  CASE
    WHEN gr.gr_id IS NULL THEN 'Missing GR'
    WHEN i.invoice_id IS NULL THEN 'Missing Invoice'
    WHEN i.match_status = 'Matched' AND gr.fulfillment_rate >= 95 THEN 'Full Match'
    WHEN i.match_status != 'Matched' THEN i.match_status
    WHEN gr.fulfillment_rate < 95 THEN 'Quantity Variance'
    ELSE 'Partial Match'
  END AS three_way_status,
  ROUND(ABS(COALESCE(i.invoice_amount, 0) - po.total_amount), 2) AS price_variance,
  po.business_unit,
  current_timestamp() AS calculated_at
FROM LIVE.silver_purchase_orders po
JOIN LIVE.silver_suppliers s ON po.supplier_id = s.supplier_id
LEFT JOIN LIVE.silver_goods_receipts gr ON po.po_id = gr.po_id
LEFT JOIN LIVE.silver_invoices i ON po.po_id = i.po_id
WHERE po.status NOT IN ('Cancelled', 'Open');

CREATE OR REFRESH MATERIALIZED VIEW gold_payment_aging
COMMENT "Payment aging analysis for cash flow management"
AS SELECT
  i.supplier_id,
  s.supplier_name,
  s.category,
  i.invoice_id,
  i.invoice_amount,
  i.invoice_date,
  i.due_date,
  i.status AS invoice_status,
  p.payment_id,
  p.payment_date,
  p.final_amount AS paid_amount,
  CASE
    WHEN p.payment_id IS NOT NULL THEN 'Paid'
    WHEN i.due_date < current_date() AND DATEDIFF(current_date(), i.due_date) <= 30 THEN '1-30 Days Overdue'
    WHEN i.due_date < current_date() AND DATEDIFF(current_date(), i.due_date) <= 60 THEN '31-60 Days Overdue'
    WHEN i.due_date < current_date() AND DATEDIFF(current_date(), i.due_date) <= 90 THEN '61-90 Days Overdue'
    WHEN i.due_date < current_date() THEN '90+ Days Overdue'
    WHEN DATEDIFF(i.due_date, current_date()) <= 7 THEN 'Due Within 7 Days'
    WHEN DATEDIFF(i.due_date, current_date()) <= 30 THEN 'Due Within 30 Days'
    ELSE 'Due Later'
  END AS aging_bucket,
  CASE
    WHEN p.payment_id IS NOT NULL THEN 0
    ELSE i.invoice_amount
  END AS outstanding_amount,
  current_timestamp() AS calculated_at
FROM LIVE.silver_invoices i
JOIN LIVE.silver_suppliers s ON i.supplier_id = s.supplier_id
LEFT JOIN LIVE.silver_payments p ON i.invoice_id = p.invoice_id;

CREATE OR REFRESH MATERIALIZED VIEW gold_supplier_risk_factors
COMMENT "Supplier risk scoring factors for ML model"
AS SELECT
  s.supplier_id,
  s.supplier_name,
  s.category,
  s.region,
  s.risk_tier AS current_risk_tier,
  s.on_time_delivery_pct,
  s.quality_score AS master_quality_score,
  s.invoice_accuracy_pct,
  -- Delivery metrics
  COALESCE(perf.avg_fulfillment_rate, 0) AS fulfillment_rate,
  COALESCE(perf.avg_quality_score, 0) AS avg_received_quality,
  -- Invoice metrics
  COALESCE(perf.invoice_match_rate, 0) AS invoice_match_rate,
  COALESCE(perf.total_invoices, 0) AS total_invoices,
  -- Payment metrics
  COALESCE(perf.avg_days_to_payment, 0) AS avg_payment_days,
  COALESCE(perf.total_paid, 0) AS total_paid_amount,
  -- Contract metrics
  COUNT(DISTINCT c.contract_id) AS active_contracts,
  COALESCE(SUM(c.contract_value), 0) AS total_contract_value,
  -- Calculated risk factors
  CASE
    WHEN COALESCE(perf.avg_fulfillment_rate, 100) < 90 THEN 1 ELSE 0
  END AS low_fulfillment_flag,
  CASE
    WHEN COALESCE(perf.avg_quality_score, 100) < 80 THEN 1 ELSE 0
  END AS low_quality_flag,
  CASE
    WHEN COALESCE(perf.invoice_match_rate, 100) < 85 THEN 1 ELSE 0
  END AS invoice_issues_flag,
  CASE
    WHEN COALESCE(perf.avg_days_to_payment, 0) > 45 THEN 1 ELSE 0
  END AS slow_payment_flag,
  -- Composite risk score (0-100, higher = riskier)
  ROUND(
    100 - (
      COALESCE(perf.avg_fulfillment_rate, 100) * 0.25 +
      COALESCE(perf.avg_quality_score, 100) * 0.25 +
      COALESCE(perf.invoice_match_rate, 100) * 0.25 +
      LEAST(100, 100 - COALESCE(perf.avg_days_to_payment, 0)) * 0.25
    ), 1
  ) AS calculated_risk_score,
  current_timestamp() AS calculated_at
FROM LIVE.silver_suppliers s
LEFT JOIN LIVE.gold_supplier_performance perf ON s.supplier_id = perf.supplier_id
LEFT JOIN LIVE.silver_contracts c ON s.supplier_id = c.supplier_id AND c.status = 'Active'
GROUP BY
  s.supplier_id, s.supplier_name, s.category, s.region, s.risk_tier,
  s.on_time_delivery_pct, s.quality_score, s.invoice_accuracy_pct,
  perf.avg_fulfillment_rate, perf.avg_quality_score, perf.invoice_match_rate,
  perf.total_invoices, perf.avg_days_to_payment, perf.total_paid;
