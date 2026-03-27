"""
Lakebase PostgreSQL Client for S2P Control Tower
"""
import json
import psycopg2
from psycopg2.extras import RealDictCursor
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional
from databricks.sdk import WorkspaceClient

# Import configuration
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(__file__))))
from config import Config


class LakebaseClient:
    """Client for Lakebase PostgreSQL operations"""

    def __init__(self, host: str = None, database: str = None,
                 endpoint_path: str = None):
        self.pg_host = host or Config.LAKEBASE_ENDPOINT
        self.database = database or Config.LAKEBASE_DATABASE
        self.endpoint_path = endpoint_path or Config.LAKEBASE_ENDPOINT_PATH

        self._client = None
        self._pg_token = None
        self._pg_token_expires = None
        self._pg_user = None

    def _get_client(self) -> WorkspaceClient:
        if not self._client:
            self._client = WorkspaceClient()
        return self._client

    def _get_current_user(self) -> str:
        if not self._pg_user:
            client = self._get_client()
            me = client.current_user.me()
            self._pg_user = me.user_name or me.display_name
        return self._pg_user

    def _get_pg_token(self) -> str:
        now = datetime.utcnow()
        if self._pg_token and self._pg_token_expires and now < self._pg_token_expires - timedelta(minutes=5):
            return self._pg_token

        client = self._get_client()
        cred = client.postgres.generate_database_credential(endpoint=self.endpoint_path)
        self._pg_token = cred.token
        self._pg_token_expires = now + timedelta(minutes=55)
        return self._pg_token

    def get_connection(self):
        token = self._get_pg_token()
        user = self._get_current_user()
        return psycopg2.connect(
            host=self.pg_host, database=self.database, user=user,
            password=token, sslmode='require', port=5432
        )

    def execute_query(self, query: str, params: tuple = None) -> List[Dict]:
        conn = self.get_connection()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute(query, params)
                return [dict(row) for row in cursor.fetchall()]
        finally:
            conn.close()

    def execute_update(self, query: str, params: tuple = None) -> int:
        conn = self.get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute(query, params)
                conn.commit()
                return cursor.rowcount
        finally:
            conn.close()

    # Pending Approvals
    def get_pending_approvals(self) -> List[Dict]:
        return self.execute_query("""
            SELECT * FROM s2p_operations.pending_approvals
            WHERE status = 'PENDING' ORDER BY created_at DESC
        """)

    def approve_payment(self, approval_id: int, user: str, notes: str = None) -> bool:
        conn = self.get_connection()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                # Get invoice details for audit notes
                cursor.execute("""
                    SELECT invoice_id, supplier_name, amount FROM s2p_operations.pending_approvals
                    WHERE approval_id = %s
                """, (approval_id,))
                approval = cursor.fetchone()

                cursor.execute("""
                    UPDATE s2p_operations.pending_approvals
                    SET status = 'APPROVED', approved_by = %s, approved_at = CURRENT_TIMESTAMP
                    WHERE approval_id = %s
                """, (user, approval_id))

                # Build descriptive notes
                if approval:
                    auto_notes = f"Approved payment of ${float(approval.get('amount', 0)):,.2f} to {approval.get('supplier_name', 'Unknown')} (Invoice: {approval.get('invoice_id', 'N/A')})"
                else:
                    auto_notes = "Payment approved"
                if notes:
                    auto_notes += f" | {notes}"

                cursor.execute("""
                    INSERT INTO s2p_operations.audit_log
                    (entity_type, entity_id, action, new_value, performed_by, notes)
                    VALUES ('approval', %s, 'APPROVE', '{"status": "APPROVED"}', %s, %s)
                """, (str(approval_id), user, auto_notes))
                conn.commit()
                return True
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def reject_payment(self, approval_id: int, user: str, reason: str) -> bool:
        conn = self.get_connection()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                # Get invoice details for audit notes
                cursor.execute("""
                    SELECT invoice_id, supplier_name, amount FROM s2p_operations.pending_approvals
                    WHERE approval_id = %s
                """, (approval_id,))
                approval = cursor.fetchone()

                cursor.execute("""
                    UPDATE s2p_operations.pending_approvals
                    SET status = 'REJECTED', approved_by = %s, approved_at = CURRENT_TIMESTAMP
                    WHERE approval_id = %s
                """, (user, approval_id))

                # Build descriptive notes
                if approval:
                    auto_notes = f"Rejected payment of ${float(approval.get('amount', 0)):,.2f} to {approval.get('supplier_name', 'Unknown')} (Invoice: {approval.get('invoice_id', 'N/A')}) | Reason: {reason}"
                else:
                    auto_notes = f"Payment rejected | Reason: {reason}"

                cursor.execute("""
                    INSERT INTO s2p_operations.audit_log
                    (entity_type, entity_id, action, new_value, performed_by, notes)
                    VALUES ('approval', %s, 'REJECT', '{"status": "REJECTED"}', %s, %s)
                """, (str(approval_id), user, auto_notes))
                conn.commit()
                return True
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # Risk Overrides
    def get_risk_overrides(self, supplier_id: str = None) -> List[Dict]:
        query = "SELECT * FROM s2p_operations.risk_overrides WHERE 1=1"
        params = []
        if supplier_id:
            query += " AND supplier_id = %s"
            params.append(supplier_id)
        query += " ORDER BY created_at DESC"
        return self.execute_query(query, tuple(params) if params else None)

    def create_risk_override(self, supplier_id: str, original_score: float,
                            adjusted_score: float, reason: str, user: str) -> Dict:
        conn = self.get_connection()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                cursor.execute("""
                    INSERT INTO s2p_operations.risk_overrides
                    (supplier_id, original_score, adjusted_score, reason, created_by)
                    VALUES (%s, %s, %s, %s, %s)
                    RETURNING override_id, created_at
                """, (supplier_id, original_score, adjusted_score, reason, user))
                result = dict(cursor.fetchone())
                cursor.execute("""
                    INSERT INTO s2p_operations.audit_log
                    (entity_type, entity_id, action, old_value, new_value, performed_by, notes)
                    VALUES ('risk_override', %s, 'CREATE', %s, %s, %s, %s)
                """, (
                    supplier_id,
                    json.dumps({"score": original_score}),
                    json.dumps({"score": adjusted_score}),
                    user, reason
                ))
                conn.commit()
                return {"success": True, **result}
        except Exception as e:
            conn.rollback()
            return {"success": False, "error": str(e)}
        finally:
            conn.close()

    # Match Exceptions
    def get_match_exceptions(self, status: str = None) -> List[Dict]:
        query = "SELECT * FROM s2p_operations.match_exceptions WHERE 1=1"
        params = []
        if status:
            query += " AND status = %s"
            params.append(status)
        query += " ORDER BY created_at DESC"
        return self.execute_query(query, tuple(params) if params else None)

    def resolve_exception(self, exception_id: int, resolution: str, user: str) -> bool:
        conn = self.get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    UPDATE s2p_operations.match_exceptions
                    SET status = 'RESOLVED', resolution = %s, resolved_by = %s, resolved_at = CURRENT_TIMESTAMP
                    WHERE exception_id = %s
                """, (resolution, user, exception_id))
                cursor.execute("""
                    INSERT INTO s2p_operations.audit_log
                    (entity_type, entity_id, action, new_value, performed_by, notes)
                    VALUES ('exception', %s, 'RESOLVE', '{"status": "RESOLVED"}', %s, %s)
                """, (str(exception_id), user, resolution))
                conn.commit()
                return True
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def escalate_exception(self, po_id: str, invoice_id: str, exception_type: str,
                           variance_amount: float, user: str, notes: str = None) -> Dict:
        """Create or update an exception as escalated in Lakebase"""
        conn = self.get_connection()
        try:
            with conn.cursor(cursor_factory=RealDictCursor) as cursor:
                # Check if exception already exists
                cursor.execute("""
                    SELECT exception_id FROM s2p_operations.match_exceptions
                    WHERE po_id = %s
                """, (po_id,))
                existing = cursor.fetchone()

                if existing:
                    # Update existing
                    cursor.execute("""
                        UPDATE s2p_operations.match_exceptions
                        SET status = 'ESCALATED', resolved_by = %s, resolved_at = CURRENT_TIMESTAMP
                        WHERE po_id = %s
                    """, (user, po_id))
                    exception_id = existing['exception_id']
                else:
                    # Insert new
                    cursor.execute("""
                        INSERT INTO s2p_operations.match_exceptions
                        (po_id, invoice_id, exception_type, variance_amount, status, resolved_by)
                        VALUES (%s, %s, %s, %s, 'ESCALATED', %s)
                        RETURNING exception_id
                    """, (po_id, invoice_id, exception_type, variance_amount, user))
                    result = cursor.fetchone()
                    exception_id = result['exception_id'] if result else None

                # Log to audit
                cursor.execute("""
                    INSERT INTO s2p_operations.audit_log
                    (entity_type, entity_id, action, new_value, performed_by, notes)
                    VALUES ('match_exception', %s, 'ESCALATE', '{"status": "ESCALATED"}', %s, %s)
                """, (po_id, user, notes or 'Escalated for review'))
                conn.commit()
                return {"success": True, "exception_id": exception_id}
        except Exception as e:
            conn.rollback()
            return {"success": False, "error": str(e)}
        finally:
            conn.close()

    def get_escalated_exceptions(self) -> List[Dict]:
        """Get all escalated exceptions"""
        return self.execute_query("""
            SELECT * FROM s2p_operations.match_exceptions
            WHERE status = 'ESCALATED'
            ORDER BY created_at DESC
        """)

    def update_exception_status(self, po_id: str, status: str, user: str, resolution: str = None) -> bool:
        """Update exception status (RESOLVED, WRITTEN_OFF, etc.)"""
        conn = self.get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    UPDATE s2p_operations.match_exceptions
                    SET status = %s, resolution = %s, resolved_by = %s, resolved_at = CURRENT_TIMESTAMP
                    WHERE po_id = %s
                """, (status, resolution, user, po_id))
                cursor.execute("""
                    INSERT INTO s2p_operations.audit_log
                    (entity_type, entity_id, action, new_value, performed_by, notes)
                    VALUES ('match_exception', %s, %s, %s, %s, %s)
                """, (po_id, status, json.dumps({"status": status}), user, resolution))
                conn.commit()
                return True
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def log_audit(self, entity_type: str, entity_id: str, action: str,
                  performed_by: str, notes: str = None, old_value: str = None,
                  new_value: str = None) -> bool:
        """Log an action to the audit trail"""
        conn = self.get_connection()
        try:
            with conn.cursor() as cursor:
                cursor.execute("""
                    INSERT INTO s2p_operations.audit_log
                    (entity_type, entity_id, action, old_value, new_value, performed_by, notes)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                """, (entity_type, entity_id, action, old_value, new_value, performed_by, notes))
                conn.commit()
                return True
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # Audit Log
    def get_audit_log(self, entity_type: str = None, limit: int = 50) -> List[Dict]:
        query = "SELECT * FROM s2p_operations.audit_log WHERE 1=1"
        params = []
        if entity_type:
            query += " AND entity_type = %s"
            params.append(entity_type)
        query += f" ORDER BY performed_at DESC LIMIT {limit}"
        return self.execute_query(query, tuple(params) if params else None)
