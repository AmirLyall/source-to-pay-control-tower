-- Parse Compliance Documents using ai_parse_document
-- This script extracts structured data from compliance PDFs
--
-- TEMPLATIZED: Replace ${catalog}, ${bronze_schema}, ${gold_schema} with actual values
-- Or run via notebook with spark.sql() using f-strings

-- Step 1: List all documents in the supplier_documents volume
-- This creates a view of available documents to process

CREATE OR REPLACE TEMPORARY VIEW document_listing AS
SELECT
    path AS file_path,
    name AS file_name,
    size,
    modification_time,
    -- Extract supplier_id from path structure
    REGEXP_EXTRACT(path, '/SUP-\\d+/', 0) AS supplier_folder,
    REGEXP_EXTRACT(path, 'SUP-\\d+', 0) AS supplier_id
FROM LIST_FILES('/Volumes/${catalog}/${bronze_schema}/supplier_documents/')
WHERE name LIKE '%.pdf';

-- View the documents
SELECT * FROM document_listing;


-- Step 2: Parse documents using ai_parse_document
-- This extracts text, tables, and structure from PDFs

CREATE OR REPLACE TEMPORARY VIEW parsed_documents AS
SELECT
    d.file_path,
    d.file_name,
    d.supplier_id,
    ai_parse_document(
        d.file_path,
        named_struct(
            'mode', 'STANDARD',
            'outputFormat', 'JSON'
        )
    ) AS parsed_content
FROM document_listing d;

-- View parsed results
SELECT
    file_name,
    supplier_id,
    parsed_content
FROM parsed_documents
LIMIT 5;


-- Step 3: Extract structured fields using ai_query
-- This uses the Foundation Model to interpret the parsed content

CREATE OR REPLACE TEMPORARY VIEW extracted_compliance_data AS
SELECT
    pd.file_path,
    pd.file_name,
    pd.supplier_id,
    pd.parsed_content,

    -- Use ai_query to extract structured fields from the parsed content
    ai_query(
        'databricks-claude-sonnet-4',
        CONCAT(
            'Extract the following information from this compliance document and return ONLY a valid JSON object with these exact keys. If a field is not found, use null.',
            '\n\nRequired JSON structure:',
            '\n{',
            '\n  "document_type": "ISO_9001" or "ISO_14001" or "SAFETY" or "AUDIT",',
            '\n  "certificate_number": "string",',
            '\n  "supplier_name": "string",',
            '\n  "certifying_body": "string",',
            '\n  "scope": "string",',
            '\n  "issue_date": "YYYY-MM-DD",',
            '\n  "expiry_date": "YYYY-MM-DD or null for audits",',
            '\n  "audit_score": "number 0-100 or null if not an audit",',
            '\n  "compliance_gaps": ["array of finding strings"] or [],',
            '\n  "status": "VALID" or "EXPIRED" or "COMPLETED"',
            '\n}',
            '\n\nDocument content:',
            '\n', pd.parsed_content
        )
    ) AS extracted_json

FROM parsed_documents pd;

-- View extraction results
SELECT
    file_name,
    supplier_id,
    extracted_json
FROM extracted_compliance_data
LIMIT 5;


-- Step 4: Parse the extracted JSON and insert into compliance table
-- This normalizes the data for storage

INSERT INTO ${catalog}.${gold_schema}.supplier_compliance_status
SELECT
    -- Generate unique compliance_id
    CONCAT('COMP-', UPPER(SUBSTRING(MD5(CONCAT(supplier_id, file_name)), 1, 8))) AS compliance_id,

    supplier_id,

    -- Parse JSON fields
    JSON_EXTRACT_SCALAR(extracted_json, '$.supplier_name') AS supplier_name,
    JSON_EXTRACT_SCALAR(extracted_json, '$.document_type') AS certification_type,
    JSON_EXTRACT_SCALAR(extracted_json, '$.certificate_number') AS certificate_number,
    JSON_EXTRACT_SCALAR(extracted_json, '$.certifying_body') AS certifying_body,
    JSON_EXTRACT_SCALAR(extracted_json, '$.scope') AS scope,

    -- Parse dates
    TRY_CAST(JSON_EXTRACT_SCALAR(extracted_json, '$.issue_date') AS DATE) AS issue_date,
    TRY_CAST(JSON_EXTRACT_SCALAR(extracted_json, '$.expiry_date') AS DATE) AS expiry_date,

    -- Calculate status
    CASE
        WHEN JSON_EXTRACT_SCALAR(extracted_json, '$.document_type') = 'AUDIT' THEN 'COMPLETED'
        WHEN TRY_CAST(JSON_EXTRACT_SCALAR(extracted_json, '$.expiry_date') AS DATE) IS NULL THEN 'MISSING'
        WHEN TRY_CAST(JSON_EXTRACT_SCALAR(extracted_json, '$.expiry_date') AS DATE) < CURRENT_DATE() THEN 'EXPIRED'
        WHEN DATEDIFF(TRY_CAST(JSON_EXTRACT_SCALAR(extracted_json, '$.expiry_date') AS DATE), CURRENT_DATE()) <= 90 THEN 'EXPIRING_SOON'
        ELSE 'VALID'
    END AS status,

    -- Days until expiry
    CASE
        WHEN TRY_CAST(JSON_EXTRACT_SCALAR(extracted_json, '$.expiry_date') AS DATE) IS NOT NULL
        THEN DATEDIFF(TRY_CAST(JSON_EXTRACT_SCALAR(extracted_json, '$.expiry_date') AS DATE), CURRENT_DATE())
        ELSE NULL
    END AS days_until_expiry,

    -- Audit score
    TRY_CAST(JSON_EXTRACT_SCALAR(extracted_json, '$.audit_score') AS DECIMAL(5,2)) AS audit_score,

    -- Compliance gaps array
    CASE
        WHEN JSON_EXTRACT_SCALAR(extracted_json, '$.compliance_gaps') IS NOT NULL
        THEN FROM_JSON(JSON_EXTRACT(extracted_json, '$.compliance_gaps'), 'ARRAY<STRING>')
        ELSE ARRAY()
    END AS compliance_gaps,

    -- Source tracking
    file_path AS source_document_path,
    TO_JSON(parsed_content) AS parsed_content,

    -- Timestamps
    CURRENT_TIMESTAMP() AS parsed_at,
    CURRENT_TIMESTAMP() AS updated_at

FROM extracted_compliance_data
WHERE extracted_json IS NOT NULL;


-- Step 5: Update status for all records based on current date
-- This should be run periodically to keep statuses current

UPDATE ${catalog}.${gold_schema}.supplier_compliance_status
SET
    status = CASE
        WHEN certification_type = 'AUDIT' THEN 'COMPLETED'
        WHEN expiry_date IS NULL THEN 'MISSING'
        WHEN expiry_date < CURRENT_DATE() THEN 'EXPIRED'
        WHEN DATEDIFF(expiry_date, CURRENT_DATE()) <= 90 THEN 'EXPIRING_SOON'
        ELSE 'VALID'
    END,
    days_until_expiry = CASE
        WHEN expiry_date IS NOT NULL THEN DATEDIFF(expiry_date, CURRENT_DATE())
        ELSE NULL
    END,
    updated_at = CURRENT_TIMESTAMP();


-- Verify the data
SELECT
    supplier_id,
    supplier_name,
    certification_type,
    status,
    days_until_expiry,
    audit_score,
    SIZE(COALESCE(compliance_gaps, ARRAY())) AS gap_count
FROM ${catalog}.${gold_schema}.supplier_compliance_status
ORDER BY supplier_id, certification_type;


-- Summary statistics
SELECT
    COUNT(DISTINCT supplier_id) AS total_suppliers,
    COUNT(*) AS total_certifications,
    SUM(CASE WHEN status = 'VALID' THEN 1 ELSE 0 END) AS valid,
    SUM(CASE WHEN status = 'EXPIRING_SOON' THEN 1 ELSE 0 END) AS expiring_soon,
    SUM(CASE WHEN status = 'EXPIRED' THEN 1 ELSE 0 END) AS expired,
    SUM(CASE WHEN status = 'MISSING' THEN 1 ELSE 0 END) AS missing,
    ROUND(AVG(CASE WHEN certification_type = 'AUDIT' THEN audit_score END), 1) AS avg_audit_score,
    SUM(SIZE(COALESCE(compliance_gaps, ARRAY()))) AS total_gaps
FROM ${catalog}.${gold_schema}.supplier_compliance_status;
