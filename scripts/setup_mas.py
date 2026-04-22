#!/usr/bin/env python3
"""
Create Multi-Agent Supervisor (MAS) for S2P Control Tower

This script creates a Multi-Agent Supervisor that orchestrates three specialized agents:
1. Analytics Agent (Genie Space) - SQL queries on gold tables
2. Compliance Agent (Knowledge Assistant) - RAG over policy documents
3. Risk Agent (ML Endpoint) - Supplier risk scoring

The MAS routes user questions to the appropriate agent based on intent.

Usage:
    python scripts/setup_mas.py --catalog <catalog> --warehouse-id <warehouse_id>

Or set environment variables:
    S2P_CATALOG, S2P_WAREHOUSE_ID, GENIE_SPACE_ID, S2P_KA_TILE_ID, S2P_MODEL_ENDPOINT
"""
import os
import argparse
import json
import time
from databricks.sdk import WorkspaceClient


def create_mas(
    catalog: str,
    warehouse_id: str,
    genie_space_id: str,
    ka_name: str,
    model_endpoint: str,
    mas_name: str = "S2P Supervisor Agent"
):
    """Create a Multi-Agent Supervisor for S2P operations"""

    w = WorkspaceClient()
    host = w.config.host.rstrip('/')
    token = w.config.token

    print(f"Creating Multi-Agent Supervisor: {mas_name}")
    print(f"  Warehouse: {warehouse_id}")
    print(f"  Genie Space: {genie_space_id}")
    print(f"  Knowledge Assistant: {ka_name}")
    print(f"  Risk Model Endpoint: {model_endpoint}")

    # Define the sub-agents
    agents = [
        {
            "name": "analytics",
            "type": "GENIE_SPACE",
            "genie_space_id": genie_space_id,
            "description": """Analytics agent for S2P data queries. Routes to this agent for questions about:
- Spend analysis (total spend, spend by category/supplier/time)
- Supplier performance metrics
- Invoice and payment data
- Three-way matching status
- Payment aging and trends
Example: "What is our total spend by category?" or "Which suppliers have the lowest on-time delivery rates?" """
        },
        {
            "name": "compliance",
            "type": "KNOWLEDGE_ASSISTANT",
            "ka_name": ka_name,
            "description": """Compliance knowledge agent for policy and regulatory questions. Routes to this agent for questions about:
- Procurement policies and procedures
- ISO 9001/14001 requirements
- Supplier contract terms
- Supplier code of conduct
- Audit requirements and checklists
Example: "What is the approval threshold for purchases over $100,000?" or "What are the ISO 9001 documentation requirements?" """
        },
        {
            "name": "risk",
            "type": "MODEL_ENDPOINT",
            "endpoint_name": model_endpoint,
            "description": """Risk scoring agent for supplier risk assessment. Routes to this agent for questions about:
- Supplier risk scores and ratings
- Risk factor analysis
- Risk predictions for specific suppliers
Example: "What is the risk score for Premier Supply Group?" or "Calculate risk for Acme Corp" """
        }
    ]

    # MAS configuration
    mas_config = {
        "name": mas_name.lower().replace(" ", "-"),
        "display_name": mas_name,
        "description": """S2P Control Tower Supervisor Agent orchestrating specialized sub-agents for:
- Analytics: SQL queries on S2P gold tables via Genie
- Compliance: RAG over procurement policies and ISO requirements
- Risk: ML-based supplier risk scoring

Ask any question about spend, suppliers, compliance, or risk.""",
        "warehouse_id": warehouse_id,
        "agents": agents,
        "routing_instructions": """Route the user's question to the most appropriate agent:

1. ANALYTICS agent - Use for data queries:
   - Questions about spend, amounts, totals
   - Questions about counts, trends, metrics
   - Questions asking for lists or rankings
   - Keywords: spend, invoice, payment, supplier performance, delivery, match

2. COMPLIANCE agent - Use for policy/procedure questions:
   - Questions about policies, rules, requirements
   - Questions about what should/must be done
   - Questions about ISO, audit, contract terms
   - Keywords: policy, requirement, ISO, audit, contract, code of conduct, threshold, approval

3. RISK agent - Use for risk scoring:
   - Questions explicitly asking for risk scores
   - Questions about supplier risk assessment
   - Must mention a specific supplier name for scoring
   - Keywords: risk score, risk rating, calculate risk, assess risk

If unclear, prefer ANALYTICS for data questions and COMPLIANCE for policy questions.""",
        "sample_questions": [
            "What is our total spend by category this quarter?",
            "What are the ISO 9001 documentation requirements?",
            "Calculate the risk score for Premier Supply Group",
            "Which suppliers have expiring certifications?",
            "What is the approval threshold for large purchases?",
            "Show me the top 10 suppliers by spend"
        ]
    }

    import requests
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }

    # Check for existing MAS with same name
    try:
        response = requests.get(
            f"{host}/api/2.0/serving-endpoints",
            headers=headers
        )
        if response.status_code == 200:
            endpoints = response.json().get("endpoints", [])
            for ep in endpoints:
                if ep.get("name") == mas_config["name"]:
                    print(f"\nMAS endpoint already exists: {ep.get('name')}")
                    return ep.get("name"), ep.get("id", ep.get("name"))
    except Exception as e:
        print(f"Note: Could not check existing endpoints: {e}")

    # Build the MAS payload for the AI Agents API
    mas_payload = {
        "name": mas_config["name"],
        "display_name": mas_config["display_name"],
        "description": mas_config["description"],
        "warehouse_id": warehouse_id,
        "multi_agent_config": {
            "routing_instructions": mas_config["routing_instructions"],
            "agents": []
        },
        "curated_questions": [{"question": q} for q in mas_config["sample_questions"]]
    }

    # Add agent configurations
    for agent in agents:
        agent_config = {
            "name": agent["name"],
            "description": agent["description"]
        }

        if agent["type"] == "GENIE_SPACE":
            agent_config["genie_space_config"] = {
                "space_id": agent["genie_space_id"]
            }
        elif agent["type"] == "KNOWLEDGE_ASSISTANT":
            agent_config["knowledge_assistant_config"] = {
                "name": agent["ka_name"]
            }
        elif agent["type"] == "MODEL_ENDPOINT":
            agent_config["model_endpoint_config"] = {
                "endpoint_name": agent["endpoint_name"]
            }

        mas_payload["multi_agent_config"]["agents"].append(agent_config)

    print(f"\nCreating Multi-Agent Supervisor endpoint...")

    # Try the AI Agents MAS API
    try:
        response = requests.post(
            f"{host}/api/2.0/ai-agents/multi-agent-supervisors",
            headers=headers,
            json=mas_payload
        )

        if response.status_code in [200, 201]:
            result = response.json()
            mas_id = result.get("id") or result.get("name")
            print(f"\nMulti-Agent Supervisor created successfully!")
            print(f"  Name: {mas_config['name']}")
            print(f"  ID: {mas_id}")

            # Wait for endpoint to be ready
            print("\nWaiting for MAS endpoint to be ready...")
            for i in range(60):
                try:
                    status_response = requests.get(
                        f"{host}/api/2.0/serving-endpoints/{mas_config['name']}",
                        headers=headers
                    )
                    if status_response.status_code == 200:
                        state = status_response.json().get("state", {}).get("ready", "NOT_READY")
                        config_state = status_response.json().get("state", {}).get("config_update", "UNKNOWN")
                        if state == "READY" or config_state == "NOT_UPDATING":
                            print(f"MAS endpoint ready!")
                            break
                        print(f"  Status: ready={state}, config={config_state}")
                except Exception:
                    pass
                time.sleep(10)

            return mas_config["name"], mas_id
        else:
            print(f"API response: {response.status_code} - {response.text}")
    except Exception as e:
        print(f"Error with AI Agents API: {e}")

    # Fallback: Create serving endpoint manually
    print("\nTrying alternative creation via serving endpoints API...")

    try:
        # For workspaces without MAS API, we can create a custom endpoint
        # that implements the routing logic
        alt_payload = {
            "name": mas_config["name"],
            "config": {
                "served_entities": [
                    {
                        "name": f"{mas_config['name']}-router",
                        "external_model": {
                            "name": "databricks-meta-llama-3-1-70b-instruct",
                            "provider": "databricks-model-serving",
                            "task": "llm/v1/chat"
                        }
                    }
                ],
                "auto_capture_config": {
                    "catalog_name": catalog,
                    "schema_name": "s2p_operational",
                    "table_name_prefix": "mas_inference_logs"
                }
            }
        }

        response = requests.post(
            f"{host}/api/2.0/serving-endpoints",
            headers=headers,
            json=alt_payload
        )

        if response.status_code in [200, 201]:
            result = response.json()
            print(f"\nRouting endpoint created: {mas_config['name']}")
            print("Note: Full MAS functionality requires additional configuration.")
            return mas_config["name"], result.get("id")
        else:
            print(f"Alternative creation failed: {response.status_code} - {response.text}")

    except Exception as e:
        print(f"Alternative method failed: {e}")

    # If all else fails, output configuration for manual setup
    print("\n" + "=" * 60)
    print("MAS Configuration (for manual setup):")
    print("=" * 60)
    print(json.dumps(mas_config, indent=2))

    return mas_config["name"], None


def main():
    parser = argparse.ArgumentParser(description="Create S2P Multi-Agent Supervisor")
    parser.add_argument("--catalog", default=os.environ.get("S2P_CATALOG"),
                        help="Unity Catalog name")
    parser.add_argument("--warehouse-id", default=os.environ.get("S2P_WAREHOUSE_ID"),
                        help="SQL Warehouse ID")
    parser.add_argument("--genie-space-id", default=os.environ.get("GENIE_SPACE_ID"),
                        help="Genie Space ID for analytics agent")
    parser.add_argument("--ka-name", default=os.environ.get("S2P_KA_TILE_ID", "s2p-compliance-assistant"),
                        help="Knowledge Assistant name/ID for compliance agent")
    parser.add_argument("--model-endpoint", default=os.environ.get("S2P_MODEL_ENDPOINT", "supplier-risk-scorer"),
                        help="Model endpoint name for risk agent")
    parser.add_argument("--name", default="s2p-supervisor-agent",
                        help="MAS endpoint name")

    args = parser.parse_args()

    if not args.catalog:
        print("Error: --catalog is required (or set S2P_CATALOG env var)")
        return 1

    if not args.warehouse_id:
        print("Error: --warehouse-id is required (or set S2P_WAREHOUSE_ID env var)")
        return 1

    if not args.genie_space_id:
        print("Error: --genie-space-id is required (or set GENIE_SPACE_ID env var)")
        return 1

    mas_name, mas_id = create_mas(
        catalog=args.catalog,
        warehouse_id=args.warehouse_id,
        genie_space_id=args.genie_space_id,
        ka_name=args.ka_name,
        model_endpoint=args.model_endpoint,
        mas_name=args.name
    )

    print("\n" + "=" * 60)
    print("Multi-Agent Supervisor Setup Complete!")
    print("=" * 60)
    print(f"\nEndpoint Name: {mas_name}")
    if mas_id:
        print(f"Endpoint ID: {mas_id}")
    print(f"\nUpdate app.yaml with:")
    print(f"  S2P_MAS_ENDPOINT: {mas_name}")
    print("=" * 60)

    return 0


if __name__ == "__main__":
    exit(main())
