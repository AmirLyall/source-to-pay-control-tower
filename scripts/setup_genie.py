#!/usr/bin/env python3
"""
Create Genie Space for S2P Analytics

This script creates a Genie Space with the gold layer tables for natural language analytics.

Usage:
    python scripts/setup_genie.py --catalog <catalog> --warehouse-id <warehouse_id>

Or set environment variables:
    S2P_CATALOG, S2P_WAREHOUSE_ID
"""
import os
import json
import argparse
from databricks.sdk import WorkspaceClient


def create_genie_space(
    catalog: str,
    warehouse_id: str,
    gold_schema: str = "s2p_gold",
    display_name: str = "S2P Analytics Assistant"
):
    """Create a Genie Space for S2P analytics"""

    w = WorkspaceClient()

    # Tables to include in the Genie Space
    table_identifiers = [
        f"{catalog}.{gold_schema}.gold_spend_summary",
        f"{catalog}.{gold_schema}.gold_supplier_performance",
        f"{catalog}.{gold_schema}.gold_three_way_match",
        f"{catalog}.{gold_schema}.gold_payment_aging",
        f"{catalog}.{gold_schema}.gold_supplier_risk_factors",
    ]

    description = """Natural language analytics for Source-to-Pay operations.

Ask questions about:
- Spend analysis by category, supplier, business unit
- Supplier performance metrics and KPIs
- Invoice matching status and exceptions
- Payment aging and cash flow
- Supplier risk scores and factors

Example questions:
- What is total spend by supplier category this quarter?
- Which suppliers have the lowest on-time delivery rates?
- Show me invoices with price variance exceptions
- What is the average days to payment by supplier?
- Which suppliers have high risk scores?"""

    sample_questions = [
        "What is total spend by supplier category this quarter?",
        "Which suppliers have the lowest on-time delivery rates?",
        "Show me invoices with price variance exceptions",
        "What is the average days to payment by supplier?",
        "Which suppliers have high risk scores?",
        "Show payment aging by supplier category",
        "What is our three-way match rate?",
        "Top 10 suppliers by total spend"
    ]

    # Build serialized_space - version 2 format (required)
    serialized_space = {
        "version": 2
    }

    print("Creating S2P Genie Space...")
    print(f"  Warehouse: {warehouse_id}")
    print(f"  Catalog: {catalog}")
    print(f"  Tables: {len(table_identifiers)}")

    try:
        result = w.genie.create_space(
            warehouse_id=warehouse_id,
            serialized_space=json.dumps(serialized_space),
            title=display_name,
            description=description
        )

        print(f"\nSuccess! Created Genie Space!")
        print(f"  Space ID: {result.space_id}")

        host = w.config.host.rstrip('/')
        print(f"\nGenie Space URL: {host}/genie/rooms/{result.space_id}")

        print(f"\nSample questions to try:")
        for q in sample_questions[:5]:
            print(f"  - {q}")

        print(f"\n" + "=" * 60)
        print("Update databricks.yml with:")
        print(f"  genie_space_id: {result.space_id}")
        print("=" * 60)

        return result.space_id

    except Exception as e:
        print(f"Error creating Genie Space: {e}")
        raise


def main():
    parser = argparse.ArgumentParser(description="Create S2P Genie Space")
    parser.add_argument("--catalog", default=os.environ.get("S2P_CATALOG"),
                        help="Unity Catalog name")
    parser.add_argument("--warehouse-id", default=os.environ.get("S2P_WAREHOUSE_ID"),
                        help="SQL Warehouse ID")
    parser.add_argument("--gold-schema", default="s2p_gold",
                        help="Gold schema name")
    parser.add_argument("--name", default="S2P Analytics Assistant",
                        help="Genie Space display name")

    args = parser.parse_args()

    if not args.catalog:
        print("Error: --catalog is required (or set S2P_CATALOG env var)")
        return 1

    if not args.warehouse_id:
        print("Error: --warehouse-id is required (or set S2P_WAREHOUSE_ID env var)")
        return 1

    space_id = create_genie_space(
        catalog=args.catalog,
        warehouse_id=args.warehouse_id,
        gold_schema=args.gold_schema,
        display_name=args.name
    )

    return 0


if __name__ == "__main__":
    exit(main())
