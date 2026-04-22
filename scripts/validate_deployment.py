#!/usr/bin/env python3
"""
S2P Control Tower - Deployment Validation Script

Run this script after `databricks bundle deploy` to validate everything is working.

Usage:
    python scripts/validate_deployment.py --profile <databricks-profile>

Requirements:
    pip install databricks-sdk psycopg2-binary requests pyyaml
"""

import argparse
import json
import sys
import os
import yaml
import requests
from typing import Dict, List, Tuple, Any
from dataclasses import dataclass, field
from datetime import datetime

# Add parent directory to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


@dataclass
class ValidationResult:
    component: str
    check: str
    passed: bool
    message: str = ""


@dataclass
class ValidationReport:
    results: List[ValidationResult] = field(default_factory=list)

    def add(self, component: str, check: str, passed: bool, message: str = "") -> bool:
        self.results.append(ValidationResult(component, check, passed, message))
        icon = "✅" if passed else "❌"
        print(f"{icon} [{component}] {check}: {message if message else ('PASS' if passed else 'FAIL')}")
        return passed

    @property
    def passed_count(self) -> int:
        return sum(1 for r in self.results if r.passed)

    @property
    def failed_count(self) -> int:
        return sum(1 for r in self.results if not r.passed)

    @property
    def total(self) -> int:
        return len(self.results)

    @property
    def success_rate(self) -> float:
        return 100 * self.passed_count / self.total if self.total > 0 else 0

    def print_summary(self):
        print("\n" + "=" * 60)
        print("VALIDATION SUMMARY")
        print("=" * 60)
        print(f"Total checks: {self.total}")
        print(f"Passed: {self.passed_count} ✅")
        print(f"Failed: {self.failed_count} ❌")
        print(f"Success rate: {self.success_rate:.1f}%")

        if self.failed_count > 0:
            print("\n" + "-" * 60)
            print("FAILED CHECKS:")
            print("-" * 60)
            for r in self.results:
                if not r.passed:
                    print(f"  ❌ [{r.component}] {r.check}: {r.message}")


def load_config(target: str) -> Dict[str, Any]:
    """Load configuration from databricks.yml for the specified target"""
    config_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), "databricks.yml")

    with open(config_path, 'r') as f:
        config = yaml.safe_load(f)

    # Get default variables
    variables = {}
    for var_name, var_config in config.get("variables", {}).items():
        if isinstance(var_config, dict) and "default" in var_config:
            variables[var_name] = var_config["default"]

    # Override with target-specific variables
    if target and target in config.get("targets", {}):
        target_config = config["targets"][target]
        target_vars = target_config.get("variables", {})
        variables.update(target_vars)

        # Get workspace host
        if "workspace" in target_config:
            variables["workspace_host"] = target_config["workspace"].get("host", "")

    return variables


def load_app_yaml() -> Dict[str, str]:
    """Load environment variables from app.yaml"""
    app_yaml_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), "app", "app.yaml")

    env_vars = {}
    with open(app_yaml_path, 'r') as f:
        app_config = yaml.safe_load(f)

    for env in app_config.get("env", []):
        env_vars[env["name"]] = env["value"]

    return env_vars


def run_sql_query(host: str, token: str, warehouse_id: str, query: str) -> Tuple[bool, Any]:
    """Execute a SQL query via the Databricks SQL API"""
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    payload = {
        "warehouse_id": warehouse_id,
        "statement": query,
        "wait_timeout": "30s"
    }

    response = requests.post(
        f"{host}/api/2.0/sql/statements",
        headers=headers,
        json=payload
    )

    if response.status_code != 200:
        return False, f"HTTP {response.status_code}: {response.text}"

    result = response.json()
    if result.get("status", {}).get("state") == "SUCCEEDED":
        return True, result.get("result", {}).get("data_array", [])
    else:
        error = result.get("status", {}).get("error", {}).get("message", "Unknown error")
        return False, error


def validate_tables(report: ValidationReport, host: str, token: str, warehouse_id: str,
                   catalog: str, gold_schema: str) -> None:
    """Validate Unity Catalog tables exist and have data"""
    print("\n" + "=" * 60)
    print("1. VALIDATING UNITY CATALOG TABLES")
    print("=" * 60)

    tables = [
        ("gold_supplier_risk_factors", ["supplier_id", "calculated_risk_score", "current_risk_tier"]),
        ("gold_spend_summary", ["supplier_id", "supplier_category", "total_spend"]),
        ("gold_supplier_performance", ["supplier_id"]),
        ("gold_three_way_match", ["po_id", "invoice_id"]),
        ("supplier_compliance_status", ["supplier_id", "status"]),
    ]

    for table_name, required_cols in tables:
        full_name = f"{catalog}.{gold_schema}.{table_name}"

        # Check table exists via DESCRIBE
        success, result = run_sql_query(host, token, warehouse_id, f"DESCRIBE {full_name}")
        if not success:
            report.add("Unity Catalog", f"Table {table_name} exists", False, str(result))
            continue

        report.add("Unity Catalog", f"Table {table_name} exists", True)

        # Check row count
        success, result = run_sql_query(host, token, warehouse_id, f"SELECT COUNT(*) FROM {full_name}")
        if success and result and int(result[0][0]) > 0:
            report.add("Unity Catalog", f"Table {table_name} has data", True, f"{result[0][0]} rows")
        else:
            report.add("Unity Catalog", f"Table {table_name} has data", False)


def validate_dashboard_queries(report: ValidationReport, host: str, token: str, warehouse_id: str,
                              catalog: str, gold_schema: str) -> None:
    """Validate that dashboard SQL queries execute successfully"""
    print("\n" + "=" * 60)
    print("2. VALIDATING DASHBOARD SQL QUERIES")
    print("=" * 60)

    queries = {
        "supplier_counts": f"SELECT COUNT(DISTINCT supplier_id) AS total_suppliers FROM {catalog}.{gold_schema}.gold_supplier_risk_factors",
        "risk_summary": f"SELECT COUNT(CASE WHEN calculated_risk_score >= 70 THEN 1 END) AS high_risk_count FROM {catalog}.{gold_schema}.gold_supplier_risk_factors",
        "risk_distribution": f"SELECT current_risk_tier, COUNT(*) AS cnt FROM {catalog}.{gold_schema}.gold_supplier_risk_factors GROUP BY current_risk_tier",
        "spend_by_category": f"SELECT supplier_category, SUM(total_spend) FROM {catalog}.{gold_schema}.gold_spend_summary GROUP BY supplier_category LIMIT 5",
        "compliance_status": f"SELECT status, COUNT(*) FROM {catalog}.{gold_schema}.supplier_compliance_status GROUP BY status",
    }

    for query_name, query in queries.items():
        success, result = run_sql_query(host, token, warehouse_id, query)
        if success:
            report.add("Dashboard Queries", f"Query '{query_name}'", True, f"{len(result)} rows")
        else:
            report.add("Dashboard Queries", f"Query '{query_name}'", False, str(result))


def validate_dashboard(report: ValidationReport, host: str, token: str, dashboard_id: str) -> None:
    """Validate dashboard exists and is published"""
    print("\n" + "=" * 60)
    print("3. VALIDATING DASHBOARD")
    print("=" * 60)

    if not dashboard_id:
        report.add("Dashboard", "Dashboard ID configured", False, "No dashboard_id in app.yaml")
        return

    headers = {"Authorization": f"Bearer {token}"}

    # Check dashboard exists
    response = requests.get(f"{host}/api/2.0/lakeview/dashboards/{dashboard_id}", headers=headers)
    if response.status_code == 200:
        dashboard = response.json()
        report.add("Dashboard", "Dashboard exists", True, dashboard.get("display_name", ""))
    else:
        report.add("Dashboard", "Dashboard exists", False, f"HTTP {response.status_code}")
        return

    # Check published
    response = requests.get(f"{host}/api/2.0/lakeview/dashboards/{dashboard_id}/published", headers=headers)
    if response.status_code == 200:
        report.add("Dashboard", "Dashboard is published", True)
    else:
        report.add("Dashboard", "Dashboard is published", False)


def validate_app(report: ValidationReport, host: str, token: str, app_name: str) -> str:
    """Validate app exists and is running. Returns service principal ID."""
    print("\n" + "=" * 60)
    print("4. VALIDATING APP")
    print("=" * 60)

    headers = {"Authorization": f"Bearer {token}"}

    response = requests.get(f"{host}/api/2.0/apps/{app_name}", headers=headers)
    if response.status_code != 200:
        report.add("App", "App exists", False, f"HTTP {response.status_code}")
        return ""

    app = response.json()
    report.add("App", "App exists", True, f"ID: {app.get('id', 'unknown')}")

    # Check app status
    app_status = app.get("app_status", {}).get("state", "UNKNOWN")
    if app_status == "RUNNING":
        report.add("App", "App is running", True)
    else:
        report.add("App", "App is running", False, f"State: {app_status}")

    # Check compute status
    compute_status = app.get("compute_status", {}).get("state", "UNKNOWN")
    if compute_status == "ACTIVE":
        report.add("App", "App compute is active", True)
    else:
        report.add("App", "App compute is active", False, f"State: {compute_status}")

    return app.get("service_principal_client_id", "")


def validate_lakebase(report: ValidationReport, endpoint: str, endpoint_path: str,
                     host: str, token: str) -> None:
    """Validate Lakebase tables exist"""
    print("\n" + "=" * 60)
    print("5. VALIDATING LAKEBASE")
    print("=" * 60)

    if not endpoint or not endpoint_path:
        report.add("Lakebase", "Lakebase configured", False, "Missing endpoint or endpoint_path")
        return

    try:
        import psycopg2
        from databricks.sdk import WorkspaceClient

        # Get credentials
        w = WorkspaceClient(host=host, token=token)
        cred = w.postgres.generate_database_credential(endpoint=endpoint_path)
        user = w.current_user.me().user_name

        conn = psycopg2.connect(
            host=endpoint,
            database="databricks_postgres",
            user=user,
            password=cred.token,
            sslmode='require',
            port=5432
        )
        report.add("Lakebase", "Connection successful", True)

        tables = ["s2p_operations.pending_approvals", "s2p_operations.match_exceptions"]

        with conn.cursor() as cur:
            for table in tables:
                try:
                    cur.execute(f"SELECT COUNT(*) FROM {table}")
                    count = cur.fetchone()[0]
                    report.add("Lakebase", f"Table {table}", True, f"{count} rows")
                except Exception as e:
                    report.add("Lakebase", f"Table {table}", False, str(e))

        conn.close()

    except ImportError:
        report.add("Lakebase", "psycopg2 installed", False, "pip install psycopg2-binary")
    except Exception as e:
        report.add("Lakebase", "Connection successful", False, str(e))


def main():
    parser = argparse.ArgumentParser(description="Validate S2P Control Tower deployment")
    parser.add_argument("--profile", required=True, help="Databricks CLI profile name")
    parser.add_argument("--target", default="classic-stable", help="Bundle target name")
    args = parser.parse_args()

    print("=" * 60)
    print("S2P CONTROL TOWER - DEPLOYMENT VALIDATION")
    print(f"Profile: {args.profile}")
    print(f"Target: {args.target}")
    print(f"Time: {datetime.now().isoformat()}")
    print("=" * 60)

    # Load configuration
    config = load_config(args.target)
    app_env = load_app_yaml()

    # Get credentials using Databricks SDK (handles OAuth properly)
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.config import Config

    sdk_config = Config(profile=args.profile)
    w = WorkspaceClient(config=sdk_config)

    host = sdk_config.host.rstrip("/")
    # Get auth headers from the SDK (handles OAuth token refresh)
    auth_headers = w.config.authenticate()
    token = auth_headers.get("Authorization", "").replace("Bearer ", "")

    # Extract config values
    catalog = app_env.get("S2P_CATALOG", config.get("catalog", ""))
    gold_schema = app_env.get("S2P_GOLD_SCHEMA", config.get("gold_schema", "s2p_gold"))
    warehouse_id = app_env.get("S2P_WAREHOUSE_ID", config.get("warehouse_id", ""))
    dashboard_id = app_env.get("S2P_DASHBOARD_ID", "")
    app_name = config.get("app_name", "s2p-control-tower")
    lakebase_endpoint = app_env.get("S2P_LAKEBASE_ENDPOINT", "")
    lakebase_endpoint_path = app_env.get("S2P_LAKEBASE_ENDPOINT_PATH", "")

    print(f"\nCatalog: {catalog}")
    print(f"Warehouse ID: {warehouse_id}")
    print(f"Dashboard ID: {dashboard_id}")
    print(f"App Name: {app_name}")

    # Run validations
    report = ValidationReport()

    validate_tables(report, host, token, warehouse_id, catalog, gold_schema)
    validate_dashboard_queries(report, host, token, warehouse_id, catalog, gold_schema)
    validate_dashboard(report, host, token, dashboard_id)
    sp_id = validate_app(report, host, token, app_name)
    validate_lakebase(report, lakebase_endpoint, lakebase_endpoint_path, host, token)

    # Print summary
    report.print_summary()

    # Exit with appropriate code
    if report.failed_count > 0:
        print(f"\n⚠️  {report.failed_count} checks failed. Review errors above.")
        sys.exit(1)
    else:
        print("\n🎉 ALL VALIDATION CHECKS PASSED!")
        sys.exit(0)


if __name__ == "__main__":
    main()
