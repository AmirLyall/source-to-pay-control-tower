"""
Document Intelligence Client for S2P Control Tower
Handles document parsing via ai_parse_document and compliance data queries
"""

import json
from typing import List, Dict, Any, Optional
from datetime import datetime
from databricks.sdk import WorkspaceClient

# Import configuration
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(__file__))))
from config import Config


class DocumentClient:
    """Client for document intelligence operations via SQL Warehouse"""

    def __init__(self, warehouse_id: str = None):
        self.warehouse_id = warehouse_id or Config.WAREHOUSE_ID
        self._client = None

    def _get_client(self) -> WorkspaceClient:
        if not self._client:
            self._client = WorkspaceClient()
        return self._client

    def _execute_sql(self, query: str, timeout: str = "30s") -> Dict[str, Any]:
        """Execute SQL query and return results"""
        w = self._get_client()
        result = w.statement_execution.execute_statement(
            warehouse_id=self.warehouse_id,
            statement=query,
            wait_timeout=timeout
        )
        return result

    def _execute_sql_async(self, query: str, max_wait_seconds: int = 120) -> Dict[str, Any]:
        """Execute SQL query asynchronously with polling for long-running AI queries"""
        import time

        w = self._get_client()

        # Start async execution
        result = w.statement_execution.execute_statement(
            warehouse_id=self.warehouse_id,
            statement=query,
            wait_timeout="0s"  # Async - don't wait
        )

        statement_id = result.statement_id
        start_time = time.time()

        # Poll for completion
        while time.time() - start_time < max_wait_seconds:
            status = w.statement_execution.get_statement(statement_id)
            state_val = status.status.state.value if hasattr(status.status.state, 'value') else str(status.status.state)

            if state_val in ("SUCCEEDED",):
                return status
            elif state_val in ("FAILED", "CANCELED", "CLOSED"):
                raise Exception(f"Query failed: {status.status.error.message if status.status.error else 'Unknown error'}")

            # Still running, wait and poll again
            time.sleep(1)  # Reduced from 2s for faster response

        raise Exception(f"Query timed out after {max_wait_seconds} seconds")

    def _parse_result(self, result) -> List[Dict]:
        """Parse SQL result into list of dicts with proper type conversion"""
        if not result.result or not result.result.data_array:
            return []
        columns = [col.name for col in result.manifest.schema.columns]
        rows = []
        for row in result.result.data_array:
            row_dict = dict(zip(columns, row))
            # Convert numeric fields from strings
            for key in row_dict:
                val = row_dict[key]
                if val is None:
                    continue
                # Convert known numeric fields
                if key in ('suppliers_monitored', 'total_certifications', 'valid_count',
                          'expiring_count', 'expired_count', 'missing_count', 'total_gaps',
                          'days_until_expiry'):
                    try:
                        row_dict[key] = int(val) if val else 0
                    except (ValueError, TypeError):
                        row_dict[key] = 0
                elif key in ('valid_pct', 'avg_audit_score', 'audit_score'):
                    try:
                        row_dict[key] = float(val) if val else 0.0
                    except (ValueError, TypeError):
                        row_dict[key] = 0.0
                # Parse compliance_gaps JSON array
                elif key == 'compliance_gaps':
                    if isinstance(val, str):
                        try:
                            row_dict[key] = json.loads(val)
                        except (json.JSONDecodeError, TypeError):
                            row_dict[key] = []
                    elif not isinstance(val, list):
                        row_dict[key] = []
            rows.append(row_dict)
        return rows

    # ==================== Compliance Data Queries ====================

    def get_compliance_summary(self) -> Dict[str, Any]:
        """Get overall compliance KPIs"""
        query = f"""
        SELECT
            COUNT(DISTINCT supplier_id) AS suppliers_monitored,
            COUNT(*) AS total_certifications,
            SUM(CASE WHEN status = 'VALID' THEN 1 ELSE 0 END) AS valid_count,
            SUM(CASE WHEN status = 'EXPIRING_SOON' THEN 1 ELSE 0 END) AS expiring_count,
            SUM(CASE WHEN status = 'EXPIRED' THEN 1 ELSE 0 END) AS expired_count,
            SUM(CASE WHEN status = 'MISSING' THEN 1 ELSE 0 END) AS missing_count,
            ROUND(
                SUM(CASE WHEN status = 'VALID' THEN 1 ELSE 0 END) * 100.0 /
                NULLIF(COUNT(*), 0),
                1
            ) AS valid_pct,
            SUM(SIZE(COALESCE(compliance_gaps, ARRAY()))) AS total_gaps,
            ROUND(AVG(CASE WHEN certification_type = 'AUDIT' THEN audit_score END), 1) AS avg_audit_score
        FROM {Config.get_table('gold', 'supplier_compliance_status')}
        """
        result = self._execute_sql(query)
        rows = self._parse_result(result)
        return rows[0] if rows else {}

    def get_compliance_records(self, status_filter: str = None,
                                cert_type_filter: str = None,
                                supplier_filter: str = None) -> List[Dict]:
        """Get compliance records with optional filters"""
        where_clauses = ["1=1"]

        if status_filter and status_filter != "ALL":
            where_clauses.append(f"status = '{status_filter}'")
        if cert_type_filter and cert_type_filter != "ALL":
            where_clauses.append(f"certification_type = '{cert_type_filter}'")
        if supplier_filter:
            where_clauses.append(f"supplier_name = '{supplier_filter}'")

        query = f"""
        SELECT
            compliance_id,
            supplier_id,
            supplier_name,
            certification_type,
            certificate_number,
            certifying_body,
            scope,
            issue_date,
            expiry_date,
            status,
            days_until_expiry,
            audit_score,
            compliance_gaps,
            source_document_path,
            updated_at
        FROM {Config.get_table('gold', 'supplier_compliance_status')}
        WHERE {' AND '.join(where_clauses)}
        ORDER BY
            CASE status
                WHEN 'EXPIRED' THEN 1
                WHEN 'EXPIRING_SOON' THEN 2
                WHEN 'MISSING' THEN 3
                WHEN 'VALID' THEN 4
                ELSE 5
            END,
            supplier_name,
            certification_type
        """
        result = self._execute_sql(query)
        return self._parse_result(result)

    def get_supplier_compliance(self, supplier_id: str) -> List[Dict]:
        """Get all compliance records for a specific supplier"""
        query = f"""
        SELECT
            compliance_id,
            certification_type,
            certificate_number,
            certifying_body,
            scope,
            issue_date,
            expiry_date,
            status,
            days_until_expiry,
            audit_score,
            compliance_gaps,
            source_document_path
        FROM {Config.get_table('gold', 'supplier_compliance_status')}
        WHERE supplier_id = '{supplier_id}'
        ORDER BY certification_type
        """
        result = self._execute_sql(query)
        return self._parse_result(result)

    def get_expiring_certifications(self, days: int = 90) -> List[Dict]:
        """Get certifications expiring within N days (uses status field for consistency with KPIs)"""
        query = f"""
        SELECT
            supplier_id,
            supplier_name,
            certification_type,
            certificate_number,
            expiry_date,
            days_until_expiry,
            certifying_body
        FROM {Config.get_table('gold', 'supplier_compliance_status')}
        WHERE status = 'EXPIRING_SOON'
        ORDER BY expiry_date ASC
        LIMIT 20
        """
        result = self._execute_sql(query)
        return self._parse_result(result)

    def get_compliance_gaps(self) -> List[Dict]:
        """Get all compliance gaps across suppliers"""
        query = f"""
        SELECT
            supplier_id,
            supplier_name,
            certification_type,
            EXPLODE(compliance_gaps) AS gap
        FROM {Config.get_table('gold', 'supplier_compliance_status')}
        WHERE SIZE(COALESCE(compliance_gaps, ARRAY())) > 0
        ORDER BY supplier_name
        """
        result = self._execute_sql(query)
        return self._parse_result(result)

    def get_supplier_dropdown_options(self) -> List[Dict]:
        """Get supplier options for dropdown"""
        query = f"""
        SELECT DISTINCT
            supplier_id,
            supplier_name
        FROM {Config.get_table('gold', 'supplier_compliance_status')}
        ORDER BY supplier_name
        """
        result = self._execute_sql(query)
        return self._parse_result(result)

    # ==================== Document Parsing ====================

    def parse_document(self, file_path: str) -> Dict[str, Any]:
        """Parse a document using ai_parse_document"""
        query = f"""
        SELECT
            ai_parse_document(
                '{file_path}',
                named_struct(
                    'mode', 'STANDARD',
                    'outputFormat', 'JSON'
                )
            ) AS parsed_content
        """
        result = self._execute_sql(query, timeout="50s")
        rows = self._parse_result(result)
        if rows:
            return {"success": True, "content": rows[0].get("parsed_content")}
        return {"success": False, "error": "No content parsed"}

    def extract_compliance_fields(self, parsed_content: str) -> Dict[str, Any]:
        """Extract structured compliance fields using ai_query"""
        # Escape single quotes in content
        escaped_content = parsed_content.replace("'", "''")

        query = f"""
        SELECT ai_query(
            'databricks-claude-sonnet-4',
            'Extract compliance information from this document and return a JSON object with these fields:
            document_type (ISO_9001, ISO_14001, SAFETY, or AUDIT),
            certificate_number, supplier_name, certifying_body, scope,
            issue_date (YYYY-MM-DD), expiry_date (YYYY-MM-DD or null),
            audit_score (0-100 or null), compliance_gaps (array of strings),
            status (VALID, EXPIRED, or COMPLETED).
            Return ONLY valid JSON.

            Document content:
            {escaped_content}'
        ) AS extracted_json
        """
        result = self._execute_sql(query, timeout="50s")
        rows = self._parse_result(result)
        if rows:
            try:
                extracted = json.loads(rows[0].get("extracted_json", "{}"))
                return {"success": True, "data": extracted}
            except json.JSONDecodeError:
                return {"success": False, "error": "Failed to parse extracted JSON"}
        return {"success": False, "error": "No data extracted"}

    def analyze_uploaded_document(self, file_content: bytes, filename: str) -> Dict[str, Any]:
        """
        Analyze an uploaded document using AI document parsing.

        Flow:
        1. Upload file to UC Volume (temp location)
        2. Call ai_parse_document() to extract content
        3. Call ai_query() with Claude to extract structured compliance fields
        4. Return extracted data for user review
        """
        import uuid

        try:
            w = self._get_client()

            # Step 1: Upload to UC Volume
            timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
            unique_id = str(uuid.uuid4())[:8]
            safe_filename = "".join(c if c.isalnum() or c in '._-' else '_' for c in filename)
            volume_path = f"{Config.SUPPLIER_DOCS_VOLUME}/uploads/{timestamp}_{unique_id}_{safe_filename}"

            print(f"Uploading document to: {volume_path}")

            # Upload the file
            from io import BytesIO
            w.files.upload(volume_path, BytesIO(file_content), overwrite=True)

            import time as timing_module
            print(f"Upload complete. Parsing document...")

            # Step 2: Parse document with ai_parse_document
            # Use read_files to get binary content, then pass to ai_parse_document
            parse_start = timing_module.time()
            parse_query = f"""
            SELECT ai_parse_document(
                content
            ) AS parsed_content
            FROM read_files('{volume_path}', format => 'binaryFile')
            """

            parse_result = self._execute_sql_async(parse_query, max_wait_seconds=90)
            parse_rows = self._parse_result(parse_result)

            if not parse_rows or not parse_rows[0].get('parsed_content'):
                return {
                    "success": False,
                    "error": "ai_parse_document returned no content"
                }

            parsed_content = parse_rows[0]['parsed_content']
            parse_end = timing_module.time()
            print(f"Parsed {len(parsed_content)} characters in {parse_end - parse_start:.1f}s. Extracting compliance fields...")

            # Step 3: Extract structured fields with ai_query
            # Escape single quotes for SQL
            extract_start = timing_module.time()
            escaped_content = parsed_content.replace("'", "''")
            # Truncate if too long (reduced to 8000 chars for faster LLM processing)
            if len(escaped_content) > 8000:
                escaped_content = escaped_content[:8000] + "... [truncated]"

            extract_query = f"""
            SELECT ai_query(
                'databricks-meta-llama-3-3-70b-instruct',  -- Faster than Claude Sonnet
                'You are a compliance document analyzer. Extract information from the following document and return a JSON object with these exact fields:

                - document_type: One of ISO_9001, ISO_14001, ISO_27001, SAFETY, AUDIT, SOC2, or OTHER
                - certificate_number: The certificate or document reference number
                - supplier_name: The company/organization name that holds this certification
                - certifying_body: The organization that issued the certification (e.g., TÜV, BSI, SGS)
                - scope: Brief description of what is certified (1-2 sentences max)
                - issue_date: Date issued in YYYY-MM-DD format (or null if not found)
                - expiry_date: Expiration date in YYYY-MM-DD format (or null if not applicable)
                - audit_score: Numeric score 0-100 if this is an audit report (or null)
                - compliance_gaps: Array of strings listing any findings, gaps, or non-conformities (empty array if none)
                - status: VALID if current/not expired, EXPIRED if past expiry, or COMPLETED for audits

                Return ONLY valid JSON, no explanation or markdown.

                Document content:
                {escaped_content}'
            ) AS extracted_json
            """

            extract_result = self._execute_sql_async(extract_query, max_wait_seconds=60)
            extract_end = timing_module.time()
            print(f"AI extraction completed in {extract_end - extract_start:.1f}s")
            extract_rows = self._parse_result(extract_result)

            if not extract_rows:
                return {
                    "success": False,
                    "error": "ai_query returned no results"
                }

            # Parse the extracted JSON
            extracted_json_str = extract_rows[0].get('extracted_json', '{}')

            # Handle case where response might have markdown code blocks
            if '```json' in extracted_json_str:
                extracted_json_str = extracted_json_str.split('```json')[1].split('```')[0]
            elif '```' in extracted_json_str:
                extracted_json_str = extracted_json_str.split('```')[1].split('```')[0]

            try:
                extracted_data = json.loads(extracted_json_str.strip())
            except json.JSONDecodeError as e:
                print(f"JSON parse error: {e}")
                print(f"Raw response: {extracted_json_str[:500]}")
                return {
                    "success": False,
                    "error": f"Failed to parse AI response as JSON: {str(e)}"
                }

            # Add metadata
            extracted_data['filename'] = filename
            extracted_data['file_size'] = len(file_content)
            extracted_data['volume_path'] = volume_path
            extracted_data['parsed_at'] = datetime.now().isoformat()

            # Include raw parsed content preview (first 1500 chars for UI display)
            extracted_data['raw_parse_preview'] = parsed_content[:1500] + ('...' if len(parsed_content) > 1500 else '')
            extracted_data['raw_parse_length'] = len(parsed_content)

            # Ensure compliance_gaps is a list
            if not isinstance(extracted_data.get('compliance_gaps'), list):
                extracted_data['compliance_gaps'] = []

            total_time = timing_module.time() - parse_start
            print(f"Extraction complete: {extracted_data.get('document_type')} for {extracted_data.get('supplier_name')} (total: {total_time:.1f}s)")

            return {
                "success": True,
                "message": "Document analyzed with AI",
                "data": extracted_data
            }

        except Exception as e:
            print(f"Document analysis error: {str(e)}")
            import traceback
            traceback.print_exc()
            return {
                "success": False,
                "error": f"Analysis failed: {str(e)}"
            }

    def save_compliance_record(self, data: Dict[str, Any], supplier_id: str = None) -> Dict[str, Any]:
        """
        Save extracted compliance data to the database.

        Args:
            data: Extracted compliance data from analyze_uploaded_document
            supplier_id: Optional supplier ID to associate (generates new if not provided)

        Returns:
            Success status and the created compliance_id
        """
        import uuid

        try:
            # Generate IDs
            compliance_id = f"COMP-{datetime.now().strftime('%Y%m%d')}-{str(uuid.uuid4())[:8].upper()}"

            if not supplier_id:
                # Generate a new supplier ID for uploaded docs
                supplier_id = f"SUP-UPLOAD-{str(uuid.uuid4())[:8].upper()}"

            # Map document_type to certification_type
            doc_type = data.get('document_type', 'OTHER')
            cert_type_map = {
                'ISO_9001': 'ISO_9001',
                'ISO_14001': 'ISO_14001',
                'ISO_27001': 'ISO_27001',
                'SAFETY': 'SAFETY',
                'AUDIT': 'AUDIT',
                'SOC2': 'SOC2',
            }
            certification_type = cert_type_map.get(doc_type, 'OTHER')

            # Calculate status based on expiry
            status = data.get('status', 'VALID')
            expiry_date = data.get('expiry_date')
            days_until_expiry = None

            if expiry_date and certification_type != 'AUDIT':
                try:
                    expiry_dt = datetime.strptime(expiry_date, '%Y-%m-%d')
                    days_until_expiry = (expiry_dt - datetime.now()).days
                    if days_until_expiry < 0:
                        status = 'EXPIRED'
                    elif days_until_expiry <= 90:
                        status = 'EXPIRING_SOON'
                    else:
                        status = 'VALID'
                except ValueError:
                    pass

            if certification_type == 'AUDIT':
                status = 'COMPLETED'

            # Prepare values for SQL
            supplier_name = data.get('supplier_name', 'Unknown').replace("'", "''")
            cert_number = (data.get('certificate_number') or '').replace("'", "''")
            certifying_body = (data.get('certifying_body') or '').replace("'", "''")
            scope = (data.get('scope') or '').replace("'", "''")
            issue_date = data.get('issue_date') or datetime.now().strftime('%Y-%m-%d')

            # Debug: Log exactly what we're saving
            print(f"[DEBUG SAVE] Input data supplier_name: '{data.get('supplier_name')}'")
            print(f"[DEBUG SAVE] Escaped supplier_name for INSERT: '{supplier_name}'")
            audit_score = data.get('audit_score')
            compliance_gaps = data.get('compliance_gaps', [])
            volume_path = (data.get('volume_path') or '').replace("'", "''")

            # Get parsed content preview for storage (truncate to avoid huge strings)
            parsed_content = (data.get('raw_parse_preview') or '').replace("'", "''")
            if len(parsed_content) > 5000:
                parsed_content = parsed_content[:5000]

            # Build compliance_gaps array string
            gaps_sql = "ARRAY(" + ", ".join([f"'{g.replace(chr(39), chr(39)+chr(39))}'" for g in compliance_gaps]) + ")" if compliance_gaps else "ARRAY()"

            # Build the INSERT query
            query = f"""
            INSERT INTO {Config.get_table('gold', 'supplier_compliance_status')} (
                compliance_id,
                supplier_id,
                supplier_name,
                certification_type,
                certificate_number,
                certifying_body,
                scope,
                issue_date,
                expiry_date,
                status,
                days_until_expiry,
                audit_score,
                compliance_gaps,
                source_document_path,
                parsed_content,
                parsed_at,
                updated_at
            ) VALUES (
                '{compliance_id}',
                '{supplier_id}',
                '{supplier_name}',
                '{certification_type}',
                '{cert_number}',
                '{certifying_body}',
                '{scope}',
                '{issue_date}',
                {f"'{expiry_date}'" if expiry_date else 'NULL'},
                '{status}',
                {days_until_expiry if days_until_expiry is not None else 'NULL'},
                {audit_score if audit_score is not None else 'NULL'},
                {gaps_sql},
                '{volume_path}',
                '{parsed_content}',
                CURRENT_TIMESTAMP(),
                CURRENT_TIMESTAMP()
            )
            """

            print(f"Executing INSERT for {compliance_id}...")
            result = self._execute_sql(query)
            print(f"INSERT result: {result}")

            print(f"Saved compliance record: {compliance_id} for {supplier_name}")

            return {
                "success": True,
                "compliance_id": compliance_id,
                "supplier_id": supplier_id,
                "message": f"Compliance record saved for {supplier_name}"
            }

        except Exception as e:
            print(f"Error saving compliance record: {str(e)}")
            import traceback
            traceback.print_exc()
            return {
                "success": False,
                "error": f"Failed to save: {str(e)}"
            }

    def check_duplicate(self, certificate_number: str, supplier_name: str) -> Dict[str, Any]:
        """
        Check if a compliance record already exists with same cert number and supplier.
        Returns existing record if found.
        """
        if not certificate_number or not supplier_name:
            return {"exists": False}

        try:
            # Escape for SQL
            cert_num = certificate_number.replace("'", "''")
            supplier = supplier_name.replace("'", "''")

            query = f"""
            SELECT
                compliance_id,
                supplier_id,
                supplier_name,
                certification_type,
                certificate_number,
                issue_date,
                expiry_date,
                status,
                source_document_path
            FROM {Config.get_table('gold', 'supplier_compliance_status')}
            WHERE certificate_number = '{cert_num}'
              AND supplier_name = '{supplier}'
            LIMIT 1
            """

            result = self._execute_sql(query)
            rows = self._parse_result(result)

            if rows:
                return {
                    "exists": True,
                    "existing_record": rows[0]
                }
            return {"exists": False}

        except Exception as e:
            print(f"Error checking duplicate: {str(e)}")
            return {"exists": False, "error": str(e)}

    def delete_compliance_record(self, compliance_id: str, delete_file: bool = True) -> Dict[str, Any]:
        """
        Delete a compliance record and optionally its source file.
        """
        try:
            # First get the record to find the file path
            query = f"""
            SELECT source_document_path
            FROM {Config.get_table('gold', 'supplier_compliance_status')}
            WHERE compliance_id = '{compliance_id}'
            """
            result = self._execute_sql(query)
            rows = self._parse_result(result)

            file_path = None
            if rows and rows[0].get('source_document_path'):
                file_path = rows[0]['source_document_path']

            # Delete the record
            delete_query = f"""
            DELETE FROM {Config.get_table('gold', 'supplier_compliance_status')}
            WHERE compliance_id = '{compliance_id}'
            """
            self._execute_sql(delete_query)

            # Optionally delete the file from volume
            file_deleted = False
            if delete_file and file_path:
                try:
                    w = self._get_client()
                    w.files.delete(file_path)
                    file_deleted = True
                    print(f"Deleted file: {file_path}")
                except Exception as fe:
                    print(f"Could not delete file {file_path}: {fe}")

            return {
                "success": True,
                "message": f"Record {compliance_id} deleted" + (" (file also removed)" if file_deleted else ""),
                "file_deleted": file_deleted
            }

        except Exception as e:
            print(f"Error deleting record: {str(e)}")
            return {
                "success": False,
                "error": f"Delete failed: {str(e)}"
            }

    # ==================== PDF File Operations ====================

    def get_pdf_content(self, volume_path: str) -> Dict[str, Any]:
        """
        Fetch PDF content from a UC volume path.
        Returns base64 encoded content for embedding in an iframe.
        Requires volume resource in app.yaml for access.
        """
        import base64

        if not volume_path:
            return {"success": False, "error": "No document path provided"}

        try:
            w = self._get_client()

            # Clean up path - ensure it starts correctly
            if not volume_path.startswith('/Volumes/'):
                volume_path = f"/Volumes/{volume_path.lstrip('/')}"

            # Read file from volume using Files API
            response = w.files.download(volume_path)

            # Handle different SDK response types
            if hasattr(response, 'contents'):
                # Newer SDK returns DownloadResponse with contents attribute
                content = response.contents.read()
            elif hasattr(response, 'read'):
                # Direct file-like response
                content = response.read()
            else:
                # Try iterating (streaming response)
                content = b''.join(response)

            if not content:
                return {"success": False, "error": "File is empty"}

            # Encode as base64 for embedding
            b64_content = base64.b64encode(content).decode('utf-8')

            return {
                "success": True,
                "content": b64_content,
                "size": len(content),
                "path": volume_path
            }
        except Exception as e:
            error_msg = str(e)
            print(f"PDF download error for {volume_path}: {error_msg}")
            return {
                "success": False,
                "error": f"Could not load PDF: {error_msg}"
            }

    # ==================== Compliance Status Updates ====================

    def refresh_compliance_status(self) -> Dict[str, Any]:
        """Refresh all compliance statuses based on current date"""
        query = f"""
        UPDATE {Config.get_table('gold', 'supplier_compliance_status')}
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
            updated_at = CURRENT_TIMESTAMP()
        """
        try:
            self._execute_sql(query)
            return {"success": True, "message": "Compliance statuses refreshed"}
        except Exception as e:
            return {"success": False, "error": str(e)}
