"""
Centralized Configuration for S2P Control Tower

This module provides environment-based configuration for all Databricks resources.
In deployed Databricks Apps, values come from app.yaml environment variables.
For local development, uses fallback defaults matching the current workspace.

Usage:
    from config import Config

    # Get a table name
    table = Config.get_table("gold", "supplier_compliance_status")

    # Access individual settings
    warehouse_id = Config.WAREHOUSE_ID
"""
import os


class Config:
    """Centralized configuration for S2P Control Tower.

    All values can be overridden via environment variables (set by app.yaml).
    Default values are for the fevm-lyall-stable workspace.
    """

    # ==================== Unity Catalog ====================
    CATALOG = os.getenv("S2P_CATALOG", "lyall_stable_d0cd8n_catalog")
    BRONZE_SCHEMA = os.getenv("S2P_BRONZE_SCHEMA", "s2p_bronze")
    SILVER_SCHEMA = os.getenv("S2P_SILVER_SCHEMA", "s2p_silver")
    GOLD_SCHEMA = os.getenv("S2P_GOLD_SCHEMA", "s2p_gold")
    OPERATIONAL_SCHEMA = os.getenv("S2P_OPERATIONAL_SCHEMA", "s2p_operational")

    # ==================== SQL Warehouse ====================
    WAREHOUSE_ID = os.getenv("S2P_WAREHOUSE_ID", "9eb06d783a44a34d")

    # ==================== Genie Space ====================
    GENIE_SPACE_ID = os.getenv("GENIE_SPACE_ID", "01f121b2f3e01e41a35252fcdc16eb75")

    # ==================== Lakeflow Pipeline ====================
    PIPELINE_ID = os.getenv("S2P_PIPELINE_ID", "dde274e1-609d-46b9-bd27-2d8d1e11eb82")

    # ==================== Lakebase PostgreSQL ====================
    LAKEBASE_PROJECT_NAME = os.getenv("S2P_LAKEBASE_PROJECT", "s2p-operations-db")
    LAKEBASE_PROJECT_ID = os.getenv("S2P_LAKEBASE_PROJECT_ID", "28cbfbb1-eb39-4ea2-9c8e-80dc5bdc1174")
    LAKEBASE_BRANCH_ID = os.getenv("S2P_LAKEBASE_BRANCH_ID", "br-divine-butterfly-d2nqu7a4")
    LAKEBASE_ENDPOINT = os.getenv("S2P_LAKEBASE_ENDPOINT", "ep-plain-forest-d276rwbi.database.us-east-1.cloud.databricks.com")
    LAKEBASE_DATABASE = os.getenv("S2P_LAKEBASE_DATABASE", "databricks_postgres")
    LAKEBASE_SCHEMA = os.getenv("S2P_LAKEBASE_SCHEMA", "s2p_operations")
    LAKEBASE_ENDPOINT_PATH = os.getenv(
        "S2P_LAKEBASE_ENDPOINT_PATH",
        "projects/s2p-operations-db/branches/production/endpoints/primary"
    )

    # ==================== Model Serving ====================
    MODEL_ENDPOINT_NAME = os.getenv("S2P_MODEL_ENDPOINT", "supplier-risk-scorer")

    # ==================== Multi-Agent Supervisor ====================
    MAS_ENDPOINT_NAME = os.getenv("S2P_MAS_ENDPOINT", "mas-26c74dd3-endpoint")
    KA_TILE_ID = os.getenv("S2P_KA_TILE_ID", "8d4622dd-f69a-4cfd-89b9-388833757679")
    KA_ENDPOINT_NAME = os.getenv("S2P_KA_ENDPOINT", "ka-8d4622dd-endpoint")

    # ==================== AI/BI Dashboard ====================
    DASHBOARD_ID = os.getenv("S2P_DASHBOARD_ID", "01f121a4062c1acbb49ef14037e78c06")

    # ==================== Workspace ====================
    WORKSPACE_HOST = os.getenv("DATABRICKS_HOST", "https://fevm-lyall-stable-d0cd8n.cloud.databricks.com")
    # Strip trailing slash if present
    if WORKSPACE_HOST.endswith("/"):
        WORKSPACE_HOST = WORKSPACE_HOST[:-1]
    # Ensure https:// prefix
    if not WORKSPACE_HOST.startswith("http"):
        WORKSPACE_HOST = f"https://{WORKSPACE_HOST}"

    WORKSPACE_ORG_ID = os.getenv("S2P_WORKSPACE_ORG_ID", "7474658191055881")

    # ==================== Volume Paths ====================
    RAW_DATA_VOLUME = os.getenv(
        "S2P_RAW_DATA_VOLUME",
        f"/Volumes/{os.getenv('S2P_CATALOG', 'lyall_stable_d0cd8n_catalog')}/{os.getenv('S2P_BRONZE_SCHEMA', 's2p_bronze')}/raw_data"
    )
    SUPPLIER_DOCS_VOLUME = os.getenv(
        "S2P_SUPPLIER_DOCS_VOLUME",
        f"/Volumes/{os.getenv('S2P_CATALOG', 'lyall_stable_d0cd8n_catalog')}/{os.getenv('S2P_BRONZE_SCHEMA', 's2p_bronze')}/supplier_documents"
    )

    # ==================== Helper Methods ====================

    @classmethod
    def get_table(cls, layer: str, table_name: str) -> str:
        """Get fully qualified table name."""
        schema_map = {
            "bronze": cls.BRONZE_SCHEMA,
            "silver": cls.SILVER_SCHEMA,
            "gold": cls.GOLD_SCHEMA,
            "operational": cls.OPERATIONAL_SCHEMA,
        }
        if layer not in schema_map:
            raise ValueError(f"Invalid layer '{layer}'. Must be one of: {list(schema_map.keys())}")
        return f"{cls.CATALOG}.{schema_map[layer]}.{table_name}"

    @classmethod
    def get_model_registered_name(cls) -> str:
        """Get fully qualified model name."""
        return f"{cls.CATALOG}.{cls.OPERATIONAL_SCHEMA}.supplier_risk_scorer"

    @classmethod
    def get_volume_path(cls, schema: str, volume_name: str, subpath: str = "") -> str:
        """Get a volume path with optional subpath."""
        base_path = f"/Volumes/{cls.CATALOG}/{schema}/{volume_name}"
        if subpath:
            return f"{base_path}/{subpath.lstrip('/')}"
        return base_path
