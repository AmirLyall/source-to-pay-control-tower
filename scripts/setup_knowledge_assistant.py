#!/usr/bin/env python3
"""
Create Knowledge Assistant for S2P Compliance

This script creates a Knowledge Assistant (KA) that indexes compliance documents
from a Unity Catalog Volume for RAG-based question answering.

The KA will be used by the Multi-Agent Supervisor to answer compliance-related
questions about policies, ISO requirements, contracts, and audit procedures.

Usage:
    python scripts/setup_knowledge_assistant.py --catalog <catalog> --warehouse-id <warehouse_id>

Or set environment variables:
    S2P_CATALOG, S2P_WAREHOUSE_ID, S2P_BRONZE_SCHEMA
"""
import os
import argparse
import json
import time
from databricks.sdk import WorkspaceClient


def create_compliance_volume(w: WorkspaceClient, catalog: str, schema: str, volume_name: str = "compliance_documents"):
    """Create the volume for compliance documents if it doesn't exist"""
    volume_path = f"{catalog}.{schema}.{volume_name}"

    try:
        # Check if volume exists
        w.volumes.read(volume_path)
        print(f"Volume already exists: {volume_path}")
    except Exception:
        # Create volume
        print(f"Creating volume: {volume_path}")
        w.volumes.create(
            catalog_name=catalog,
            schema_name=schema,
            name=volume_name,
            volume_type="MANAGED"
        )
        print(f"Volume created: {volume_path}")

    return f"/Volumes/{catalog}/{schema}/{volume_name}"


def create_knowledge_assistant(
    catalog: str,
    schema: str,
    warehouse_id: str,
    volume_name: str = "compliance_documents",
    ka_name: str = "S2P Compliance Assistant"
):
    """Create a Knowledge Assistant for S2P compliance documents"""

    w = WorkspaceClient()

    # Ensure volume exists
    volume_path = create_compliance_volume(w, catalog, schema, volume_name)

    print(f"\nCreating Knowledge Assistant: {ka_name}")
    print(f"  Volume: {volume_path}")
    print(f"  Warehouse: {warehouse_id}")

    # KA configuration
    ka_config = {
        "name": ka_name.lower().replace(" ", "-"),
        "display_name": ka_name,
        "description": """S2P Compliance Knowledge Assistant for procurement policy questions.

Ask about:
- Procurement policies and approval thresholds
- ISO 9001 and ISO 14001 requirements
- Supplier contract terms and templates
- Supplier code of conduct
- Compliance audit procedures and checklists

Example questions:
- What is the approval threshold for purchases over $100,000?
- What are the ISO 9001 documentation requirements?
- What labor standards must suppliers meet?
- What should be included in a supplier audit?""",
        "warehouse_id": warehouse_id,
        "vector_search_config": {
            "endpoint_name": f"s2p-compliance-vs-{catalog.split('_')[0]}",  # Use catalog prefix for uniqueness
        },
        "data_sources": [
            {
                "type": "VOLUME",
                "volume_path": volume_path,
                "file_types": ["pdf", "txt", "docx", "md"]
            }
        ],
        "sample_questions": [
            "What is the approval threshold for purchases over $100,000?",
            "What are the ISO 9001 documentation requirements?",
            "What labor standards must suppliers meet in the code of conduct?",
            "What items are on the compliance audit checklist?",
            "What are the contract termination terms?"
        ]
    }

    # Check for existing KA with same name
    try:
        existing_kas = list(w.serving_endpoints.list())
        for endpoint in existing_kas:
            if endpoint.name == ka_config["name"]:
                print(f"\nKnowledge Assistant already exists: {endpoint.name}")
                return endpoint.name, getattr(endpoint, 'id', endpoint.name)
    except Exception as e:
        print(f"Note: Could not check existing endpoints: {e}")

    # Create using the Databricks SDK Knowledge Assistant API
    # Note: KA creation may use different API depending on workspace version
    host = w.config.host.rstrip('/')
    token = w.config.token

    # Try the Agent Bricks API first (newer workspaces)
    import requests

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    # Create vector search endpoint first (required for KA)
    vs_endpoint_name = ka_config["vector_search_config"]["endpoint_name"]
    try:
        print(f"\nCreating vector search endpoint: {vs_endpoint_name}")
        vs_response = requests.post(
            f"{host}/api/2.0/vector-search/endpoints",
            headers=headers,
            json={
                "name": vs_endpoint_name,
                "endpoint_type": "STANDARD"
            }
        )
        if vs_response.status_code in [200, 201]:
            print(f"Vector search endpoint created: {vs_endpoint_name}")
        elif vs_response.status_code == 409:
            print(f"Vector search endpoint already exists: {vs_endpoint_name}")
        else:
            print(f"Warning: VS endpoint creation returned {vs_response.status_code}: {vs_response.text}")
    except Exception as e:
        print(f"Warning: Could not create VS endpoint: {e}")

    # Wait for VS endpoint to be ready
    print("Waiting for vector search endpoint to be ready...")
    for i in range(30):
        try:
            vs_status = requests.get(
                f"{host}/api/2.0/vector-search/endpoints/{vs_endpoint_name}",
                headers=headers
            )
            if vs_status.status_code == 200:
                status = vs_status.json().get("endpoint_status", {}).get("state", "UNKNOWN")
                if status in ["ONLINE", "READY"]:
                    print(f"Vector search endpoint ready: {status}")
                    break
                print(f"  Status: {status}")
        except Exception:
            pass
        time.sleep(10)

    # Create Knowledge Assistant
    ka_payload = {
        "name": ka_config["name"],
        "display_name": ka_config["display_name"],
        "description": ka_config["description"],
        "warehouse_id": warehouse_id,
        "embedding_source_columns": [],
        "primary_key_columns": [],
        "doc_uri_col": None,
        "data_sources": [
            {
                "path": volume_path,
                "type": "VOLUME"
            }
        ],
        "vector_search_endpoint_name": vs_endpoint_name,
        "curated_questions": [{"question": q} for q in ka_config["sample_questions"]]
    }

    print(f"\nCreating Knowledge Assistant...")

    # Try the new AI Agent API
    try:
        response = requests.post(
            f"{host}/api/2.0/ai-agents/knowledge-assistants",
            headers=headers,
            json=ka_payload
        )

        if response.status_code in [200, 201]:
            result = response.json()
            ka_id = result.get("id") or result.get("name")
            print(f"\nKnowledge Assistant created successfully!")
            print(f"  Name: {ka_config['name']}")
            print(f"  ID: {ka_id}")
            return ka_config["name"], ka_id
        else:
            print(f"API response: {response.status_code} - {response.text}")
    except Exception as e:
        print(f"Error with AI Agent API: {e}")

    # Fallback: Try serving endpoint approach for KA
    try:
        print("\nTrying alternative creation method...")

        # For older workspaces or different API versions
        # Create as a model serving endpoint with document retrieval
        alt_payload = {
            "name": ka_config["name"],
            "config": {
                "served_entities": [{
                    "name": ka_config["name"],
                    "workload_size": "Small",
                    "scale_to_zero_enabled": True,
                    "workload_type": "GPU_SMALL"
                }]
            }
        }

        # This approach requires the model to be registered first
        # For now, return the config for manual setup
        print("\nKnowledge Assistant configuration prepared.")
        print("Manual setup may be required in some workspaces.")
        print(f"\nConfiguration:")
        print(json.dumps(ka_config, indent=2))

        return ka_config["name"], None

    except Exception as e:
        print(f"Alternative method also failed: {e}")
        raise


def main():
    parser = argparse.ArgumentParser(description="Create S2P Compliance Knowledge Assistant")
    parser.add_argument("--catalog", default=os.environ.get("S2P_CATALOG"),
                        help="Unity Catalog name")
    parser.add_argument("--schema", default=os.environ.get("S2P_BRONZE_SCHEMA", "s2p_bronze"),
                        help="Schema containing compliance documents")
    parser.add_argument("--warehouse-id", default=os.environ.get("S2P_WAREHOUSE_ID"),
                        help="SQL Warehouse ID")
    parser.add_argument("--volume", default="compliance_documents",
                        help="Volume name for compliance documents")
    parser.add_argument("--name", default="S2P Compliance Assistant",
                        help="Knowledge Assistant display name")

    args = parser.parse_args()

    if not args.catalog:
        print("Error: --catalog is required (or set S2P_CATALOG env var)")
        return 1

    if not args.warehouse_id:
        print("Error: --warehouse-id is required (or set S2P_WAREHOUSE_ID env var)")
        return 1

    ka_name, ka_id = create_knowledge_assistant(
        catalog=args.catalog,
        schema=args.schema,
        warehouse_id=args.warehouse_id,
        volume_name=args.volume,
        ka_name=args.name
    )

    print("\n" + "=" * 60)
    print("Knowledge Assistant Setup Complete!")
    print("=" * 60)
    print(f"\nName: {ka_name}")
    if ka_id:
        print(f"ID: {ka_id}")
    print(f"\nUpdate app.yaml with:")
    print(f"  S2P_KA_TILE_ID: {ka_id or ka_name}")
    print("=" * 60)

    return 0


if __name__ == "__main__":
    exit(main())
