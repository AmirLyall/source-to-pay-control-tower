# Databricks notebook source
# MAGIC %md
# MAGIC # Setup Lakebase PostgreSQL for S2P Operations
# MAGIC
# MAGIC This notebook creates the Lakebase (PostgreSQL) database for operational data:
# MAGIC - Payment approval queue
# MAGIC - Risk score overrides
# MAGIC - Audit log
# MAGIC - Match exceptions
# MAGIC
# MAGIC **Prerequisites:**
# MAGIC - Lakebase feature enabled in workspace
# MAGIC - Appropriate permissions to create Lakebase projects

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("lakebase_project_name", "s2p-operations-db", "Lakebase Project Name")
dbutils.widgets.text("lakebase_schema", "s2p_operations", "Lakebase Schema Name")

project_name = dbutils.widgets.get("lakebase_project_name")
schema_name = dbutils.widgets.get("lakebase_schema")

print(f"Setting up Lakebase project: {project_name}")
print(f"Schema: {schema_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install Dependencies

# COMMAND ----------

# MAGIC %pip install databricks-sdk psycopg2-binary
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Re-read parameters after Python restart

# COMMAND ----------

project_name = dbutils.widgets.get("lakebase_project_name")
schema_name = dbutils.widgets.get("lakebase_schema")
print(f"Setting up Lakebase project: {project_name}")
print(f"Schema: {schema_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Databricks SDK

# COMMAND ----------

from databricks.sdk import WorkspaceClient
import time
import os

# On Databricks, use native authentication
w = WorkspaceClient(
    host=spark.conf.get("spark.databricks.workspaceUrl"),
    token=dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
)
current_user = w.current_user.me().user_name
print(f"Current user: {current_user}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check for Existing Project or Create New

# COMMAND ----------

# Try to find existing project
existing_project = None
try:
    # List projects and find by name
    # Note: The exact API may vary - this is a common pattern
    projects = list(w.lakebase.list_projects())
    for p in projects:
        if p.name == project_name:
            existing_project = p
            print(f"Found existing project: {p.name} (ID: {p.project_id})")
            break
except Exception as e:
    print(f"Could not list projects: {e}")

if not existing_project:
    print(f"Creating new Lakebase project: {project_name}")
    try:
        project = w.lakebase.create_project(
            name=project_name,
            description="S2P Control Tower operational database for approvals, audits, and exceptions"
        )
        print(f"Created project: {project.name} (ID: {project.project_id})")
        existing_project = project

        # Wait for project to be ready
        print("Waiting for project to be ready...")
        for i in range(30):
            time.sleep(10)
            project_status = w.lakebase.get_project(project.project_id)
            if project_status.state == "ACTIVE":
                print("Project is active!")
                break
            print(f"  Status: {project_status.state}")
    except Exception as e:
        print(f"Error creating project: {e}")
        print("You may need to create the Lakebase project manually via the UI.")
        dbutils.notebook.exit(f"MANUAL_SETUP_REQUIRED: Create Lakebase project '{project_name}' via UI")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Get Database Credentials

# COMMAND ----------

if existing_project:
    project_id = existing_project.project_id

    # Get the production branch endpoint
    branches = list(w.lakebase.list_branches(project_id))
    production_branch = None
    for b in branches:
        if b.name == "production" or b.is_default:
            production_branch = b
            break

    if not production_branch and branches:
        production_branch = branches[0]

    if production_branch:
        branch_id = production_branch.branch_id
        print(f"Using branch: {production_branch.name} (ID: {branch_id})")

        # Construct endpoint path
        endpoint_path = f"projects/{project_id}/branches/{branch_id}/endpoints/primary"

        # Get credentials
        cred = w.postgres.generate_database_credential(endpoint=endpoint_path)

        # Get endpoint hostname
        endpoint_info = w.lakebase.get_branch(project_id, branch_id)
        if hasattr(endpoint_info, 'endpoints') and endpoint_info.endpoints:
            host = endpoint_info.endpoints[0].host
        else:
            # Fallback - construct from common pattern
            host = f"ep-{project_name.replace('_', '-')}.database.us-east-1.cloud.databricks.com"

        print(f"Endpoint: {host}")
        print(f"Endpoint path: {endpoint_path}")
    else:
        print("No branches found. Project may still be initializing.")
        dbutils.notebook.exit("WAIT_FOR_PROJECT: Lakebase project still initializing")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Connect and Create Schema/Tables

# COMMAND ----------

import psycopg2

def setup_lakebase_schema(host, user, password, schema_name):
    """Create schema and tables in Lakebase"""

    conn = psycopg2.connect(
        host=host,
        database="databricks_postgres",
        user=user,
        password=password,
        sslmode='require',
        port=5432
    )
    conn.autocommit = True

    with conn.cursor() as cursor:
        # Create schema
        print(f"Creating schema: {schema_name}")
        cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")

        # Table 1: Pending Approvals
        print("Creating table: pending_approvals")
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {schema_name}.pending_approvals (
                approval_id SERIAL PRIMARY KEY,
                invoice_id VARCHAR(50),
                supplier_id VARCHAR(50),
                supplier_name VARCHAR(200),
                amount DECIMAL(15,2),
                status VARCHAR(20) DEFAULT 'PENDING',
                priority VARCHAR(20),
                approver VARCHAR(100),
                approved_by VARCHAR(100),
                approved_at TIMESTAMP,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # Table 2: Risk Overrides
        print("Creating table: risk_overrides")
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {schema_name}.risk_overrides (
                override_id SERIAL PRIMARY KEY,
                supplier_id VARCHAR(50),
                original_score DECIMAL(5,2),
                adjusted_score DECIMAL(5,2),
                reason TEXT,
                created_by VARCHAR(100),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # Table 3: Audit Log
        print("Creating table: audit_log")
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {schema_name}.audit_log (
                audit_id SERIAL PRIMARY KEY,
                entity_type VARCHAR(50),
                entity_id VARCHAR(50),
                action VARCHAR(50),
                old_value JSONB,
                new_value JSONB,
                performed_by VARCHAR(100),
                notes TEXT,
                performed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        # Table 4: Match Exceptions
        print("Creating table: match_exceptions")
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {schema_name}.match_exceptions (
                exception_id SERIAL PRIMARY KEY,
                invoice_id VARCHAR(50),
                po_id VARCHAR(50),
                supplier_id VARCHAR(50),
                exception_type VARCHAR(50),
                variance_amount DECIMAL(15,2),
                status VARCHAR(20) DEFAULT 'OPEN',
                resolution TEXT,
                resolved_by VARCHAR(100),
                resolved_at TIMESTAMP,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)

        print("All tables created successfully!")

    conn.close()
    return True

# Run setup
if 'host' in dir() and host:
    setup_lakebase_schema(host, current_user, cred.token, schema_name)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Insert Sample Data

# COMMAND ----------

def insert_sample_data(host, user, password, schema_name):
    """Insert sample operational data"""

    conn = psycopg2.connect(
        host=host,
        database="databricks_postgres",
        user=user,
        password=password,
        sslmode='require',
        port=5432
    )
    conn.autocommit = True

    with conn.cursor() as cursor:
        # Sample pending approvals
        print("Inserting sample pending approvals...")
        cursor.execute(f"""
            INSERT INTO {schema_name}.pending_approvals
            (invoice_id, supplier_id, supplier_name, amount, priority)
            VALUES
            ('INV-00000123', 'SUP-0001', 'Global Supply Inc', 45000.00, 'High'),
            ('INV-00000456', 'SUP-0015', 'Premier Tech Corp', 12500.00, 'Normal'),
            ('INV-00000789', 'SUP-0008', 'United Materials LLC', 78000.00, 'Urgent')
            ON CONFLICT DO NOTHING
        """)

        # Sample match exceptions
        print("Inserting sample match exceptions...")
        cursor.execute(f"""
            INSERT INTO {schema_name}.match_exceptions
            (invoice_id, po_id, supplier_id, exception_type, variance_amount)
            VALUES
            ('INV-00001234', 'PO-0001234', 'SUP-0012', 'Price Variance', 1250.00),
            ('INV-00002345', 'PO-0002345', 'SUP-0003', 'Quantity Variance', 500.00)
            ON CONFLICT DO NOTHING
        """)

        # Audit log entry
        print("Inserting initial audit log entry...")
        cursor.execute(f"""
            INSERT INTO {schema_name}.audit_log
            (entity_type, entity_id, action, performed_by, notes)
            VALUES ('system', 'setup', 'INITIALIZE', 'system', 'Initial schema setup via notebook')
        """)

        print("Sample data inserted!")

    conn.close()
    return True

# Run sample data insert
if 'host' in dir() and host:
    insert_sample_data(host, current_user, cred.token, schema_name)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Output Configuration for Bundle Variables

# COMMAND ----------

# Output the values needed for databricks.yml
print("\n" + "=" * 60)
print("Lakebase Setup Complete!")
print("=" * 60)

if 'project_id' in dir():
    print(f"\nUpdate these values in databricks.yml:")
    print(f"  lakebase_project_name: {project_name}")
    print(f"  lakebase_project_id: {project_id}")
    if 'branch_id' in dir():
        print(f"  lakebase_branch_id: {branch_id}")
    if 'host' in dir():
        print(f"  lakebase_endpoint: {host}")
    if 'endpoint_path' in dir():
        print(f"  lakebase_endpoint_path: {endpoint_path}")
    print(f"  lakebase_schema: {schema_name}")

    # Store as notebook exit value for downstream use
    exit_value = {
        "project_name": project_name,
        "project_id": project_id,
        "branch_id": branch_id if 'branch_id' in dir() else None,
        "endpoint": host if 'host' in dir() else None,
        "endpoint_path": endpoint_path if 'endpoint_path' in dir() else None,
        "schema": schema_name
    }
    dbutils.notebook.exit(str(exit_value))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC 1. **Grant OAuth role to app service principal:**
# MAGIC    - Go to Lakebase project settings
# MAGIC    - Add the app's service principal to the OAuth authorized users
# MAGIC    - Or run: `GRANT ALL ON SCHEMA {schema_name} TO {service_principal_name}`
# MAGIC
# MAGIC 2. **Update databricks.yml** with the values printed above
# MAGIC
# MAGIC 3. **Redeploy the app** to pick up the new Lakebase configuration
