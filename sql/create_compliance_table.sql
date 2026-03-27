-- Create the supplier compliance status gold table
-- This table stores parsed compliance document data for the S2P Control Tower
--
-- TEMPLATIZED: Replace ${catalog} and ${gold_schema} with actual values
-- Or run via notebook with spark.sql() using f-strings

-- Create schema if needed (usually created by DAB init job)
-- CREATE SCHEMA IF NOT EXISTS ${catalog}.${gold_schema};

-- Create the compliance status table
CREATE TABLE IF NOT EXISTS ${catalog}.${gold_schema}.supplier_compliance_status (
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
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP() COMMENT 'Last update timestamp'
)
USING DELTA
CLUSTER BY (supplier_id)
COMMENT 'Supplier compliance document intelligence - parsed from ai_parse_document';

-- Create a view for active compliance status
CREATE OR REPLACE VIEW ${catalog}.${gold_schema}.v_supplier_compliance_summary AS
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

    -- Overall compliance score (simple formula)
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

FROM ${catalog}.${gold_schema}.supplier_compliance_status
GROUP BY supplier_id, supplier_name;


-- Insert sample data for demo purposes (will be replaced by ai_parse_document output)
-- This provides initial data for the UI to display

MERGE INTO ${catalog}.${gold_schema}.supplier_compliance_status AS target
USING (
    SELECT * FROM (
        VALUES
        -- SUP-0001 - Full compliance
        ('COMP-001', 'SUP-0001', 'Global Supply Inc', 'ISO_9001', 'ISO9001-2024-001-45123', 'Bureau Veritas',
         'Manufacturing of industrial components', DATE'2024-03-15', DATE'2027-03-15', 'VALID',
         DATEDIFF(DATE'2027-03-15', CURRENT_DATE()), NULL, NULL,
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0001/iso_9001_cert.pdf'),

        ('COMP-002', 'SUP-0001', 'Global Supply Inc', 'ISO_14001', 'ISO14001-2024-001-45124', 'Bureau Veritas',
         'Environmental management in manufacturing', DATE'2024-03-15', DATE'2027-03-15', 'VALID',
         DATEDIFF(DATE'2027-03-15', CURRENT_DATE()), NULL, NULL,
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0001/iso_14001_cert.pdf'),

        ('COMP-003', 'SUP-0001', 'Global Supply Inc', 'AUDIT', 'AUD-2025-001-456', NULL,
         'Annual supplier assessment', DATE'2025-01-20', NULL, 'COMPLETED',
         NULL, 92.5, ARRAY('Minor finding: Documentation update needed'),
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0001/audit_202501.pdf'),

        -- SUP-0002 - Expiring soon
        ('COMP-004', 'SUP-0002', 'Premier Tech Corp', 'ISO_9001', 'ISO9001-2022-002-33456', 'SGS International',
         'Design and production of precision parts', DATE'2022-06-01', DATE'2025-06-01', 'EXPIRING_SOON',
         DATEDIFF(DATE'2025-06-01', CURRENT_DATE()), NULL, NULL,
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0002/iso_9001_cert.pdf'),

        ('COMP-005', 'SUP-0002', 'Premier Tech Corp', 'SAFETY', 'SAFE-2024-002-78901', 'TUV Rheinland',
         'Occupational health and safety management', DATE'2024-08-01', DATE'2025-08-01', 'VALID',
         DATEDIFF(DATE'2025-08-01', CURRENT_DATE()), NULL, NULL,
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0002/safety_cert.pdf'),

        ('COMP-006', 'SUP-0002', 'Premier Tech Corp', 'AUDIT', 'AUD-2024-002-789', NULL,
         'Annual supplier assessment', DATE'2024-11-15', NULL, 'COMPLETED',
         NULL, 85.0, ARRAY('Observation: Training records incomplete', 'Minor NC: Calibration schedule deviation'),
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0002/audit_202411.pdf'),

        -- SUP-0003 - Has expired cert
        ('COMP-007', 'SUP-0003', 'United Materials LLC', 'ISO_9001', 'ISO9001-2021-003-22334', 'DNV GL',
         'Supply chain management services', DATE'2021-09-01', DATE'2024-09-01', 'EXPIRED',
         DATEDIFF(DATE'2024-09-01', CURRENT_DATE()), NULL, NULL,
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0003/iso_9001_cert.pdf'),

        ('COMP-008', 'SUP-0003', 'United Materials LLC', 'AUDIT', 'AUD-2024-003-321', NULL,
         'Annual supplier assessment', DATE'2024-07-10', NULL, 'COMPLETED',
         NULL, 78.0, ARRAY('Minor finding: Supplier evaluation records missing dates', 'Minor NC: Corrective action response time exceeded'),
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0003/audit_202407.pdf'),

        -- SUP-0004 - Good standing
        ('COMP-009', 'SUP-0004', 'Atlantic Logistics Partners', 'ISO_9001', 'ISO9001-2023-004-55667', 'Lloyds Register',
         'Distribution and logistics operations', DATE'2023-12-01', DATE'2026-12-01', 'VALID',
         DATEDIFF(DATE'2026-12-01', CURRENT_DATE()), NULL, NULL,
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0004/iso_9001_cert.pdf'),

        ('COMP-010', 'SUP-0004', 'Atlantic Logistics Partners', 'ISO_14001', 'ISO14001-2023-004-55668', 'Lloyds Register',
         'Green logistics and transportation', DATE'2023-12-01', DATE'2026-12-01', 'VALID',
         DATEDIFF(DATE'2026-12-01', CURRENT_DATE()), NULL, NULL,
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0004/iso_14001_cert.pdf'),

        ('COMP-011', 'SUP-0004', 'Atlantic Logistics Partners', 'SAFETY', 'SAFE-2025-004-12345', 'BSI Group',
         'Workplace safety compliance', DATE'2025-01-15', DATE'2026-01-15', 'VALID',
         DATEDIFF(DATE'2026-01-15', CURRENT_DATE()), NULL, NULL,
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0004/safety_cert.pdf'),

        ('COMP-012', 'SUP-0004', 'Atlantic Logistics Partners', 'AUDIT', 'AUD-2025-004-111', NULL,
         'Annual supplier assessment', DATE'2025-02-01', NULL, 'COMPLETED',
         NULL, 96.0, ARRAY(),
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0004/audit_202502.pdf'),

        -- SUP-0005 - Missing safety cert
        ('COMP-013', 'SUP-0005', 'Central Manufacturing Group', 'ISO_9001', 'ISO9001-2024-005-77889', 'Intertek',
         'Manufacturing of industrial components', DATE'2024-05-01', DATE'2027-05-01', 'VALID',
         DATEDIFF(DATE'2027-05-01', CURRENT_DATE()), NULL, NULL,
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0005/iso_9001_cert.pdf'),

        ('COMP-014', 'SUP-0005', 'Central Manufacturing Group', 'SAFETY', NULL, NULL,
         NULL, NULL, NULL, 'MISSING',
         NULL, NULL, NULL, NULL),

        ('COMP-015', 'SUP-0005', 'Central Manufacturing Group', 'AUDIT', 'AUD-2024-005-555', NULL,
         'Annual supplier assessment', DATE'2024-09-20', NULL, 'COMPLETED',
         NULL, 88.5, ARRAY('Observation: Emergency exit signage requires replacement'),
         '/Volumes/${catalog}/${bronze_schema}/supplier_documents/SUP-0005/audit_202409.pdf')

    ) AS t(compliance_id, supplier_id, supplier_name, certification_type, certificate_number, certifying_body,
           scope, issue_date, expiry_date, status, days_until_expiry, audit_score, compliance_gaps, source_document_path)
) AS source
ON target.compliance_id = source.compliance_id
WHEN MATCHED THEN
    UPDATE SET *
WHEN NOT MATCHED THEN
    INSERT *;
