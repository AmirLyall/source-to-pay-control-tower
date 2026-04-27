# S2P Control Tower - Project Context

## Overview

**S2P Control Tower** is a Databricks App for Source-to-Pay analytics and operational management. It demonstrates an end-to-end enterprise procurement workflow using Databricks platform capabilities.

**App URL**: https://s2p-control-tower-7474652238040987.aws.databricksapps.com

**Workspace**: https://fevm-classic-stable-yjf2bi.cloud.databricks.com

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     S2P Control Tower App                        │
│                        (Dash/Python)                             │
├─────────────────────────────────────────────────────────────────┤
│  AI Assistant Tab                                                │
│  └── Multi-Agent Supervisor (MAS)                               │
│        ├── Analytics Agent (Genie Space) → SQL on gold tables   │
│        ├── Compliance Agent (Knowledge Assistant) → RAG docs    │
│        └── Risk Agent (ML Endpoint) → Supplier risk scoring     │
├─────────────────────────────────────────────────────────────────┤
│  Other Tabs: Dashboard, Risk Calculator, Approvals, Matching,   │
│              Compliance Intel, Audit Log, Architecture          │
└─────────────────────────────────────────────────────────────────┘
```

## Key Configuration

### Environment Variables (app.yaml)

| Variable | Value | Purpose |
|----------|-------|---------|
| `GENIE_SPACE_ID` | `01f13e95ef861e4aaac6a3202a83ef36` | Genie Space with 6 gold tables |
| `S2P_MAS_ENDPOINT` | `mas-26c74dd3-endpoint` | Multi-Agent Supervisor endpoint |
| `S2P_MODEL_ENDPOINT` | `supplier-risk-scorer` | ML model for risk scoring |
| `S2P_KA_TILE_ID` | `8d4622dd-f69a-4cfd-89b9-388833757679` | Knowledge Assistant tile |
| `S2P_WAREHOUSE_ID` | `e77668d9394d2650` | SQL Warehouse |
| `S2P_CATALOG` | `classic_stable_yjf2bi_catalog` | Unity Catalog |
| `S2P_PIPELINE_ID` | `b25b4052-b1fe-41a1-9498-7d929c3626b8` | Lakeflow Pipeline |
| `S2P_DASHBOARD_ID` | `01f139b322db1baf8beb227127e28e15` | AI/BI Dashboard |

### Databricks Resources

| Resource | Link |
|----------|------|
| Supervisor Agent | `/ml/bricks/sa/configure/26c74dd3-fb5f-4985-8331-df769c255b7d` |
| Model Traces | `/ml/experiments/3339465623033264/traces` |
| Genie Space | `/genie/rooms/01f13e95ef861e4aaac6a3202a83ef36` |

## Gold Tables (Genie Space)

The Genie Space has access to these 6 tables in `classic_stable_yjf2bi_catalog.s2p_gold`:

1. `gold_payment_aging` - Payment aging analysis
2. `gold_spend_summary` - Spend by category/supplier
3. `gold_supplier_performance` - Supplier KPIs
4. `gold_supplier_risk_factors` - Rule-based risk factors
5. `gold_ml_risk_scores` - **ML model risk scores (source of truth)**
6. `gold_three_way_match` - PO/Invoice/Receipt matching

**Important**: For risk scores, use `gold_ml_risk_scores.ml_risk_score` (ML model output), NOT `gold_supplier_risk_factors.risk_score` (old rule-based).

## File Structure

```
s2pDABs/
├── app/
│   ├── app.py              # Main Dash application (~5800 lines)
│   ├── app.yaml            # Databricks App configuration
│   ├── config.py           # Configuration constants
│   ├── requirements.txt    # Python dependencies
│   ├── assets/
│   │   └── custom.css      # Custom styles
│   └── src/
│       └── services/
│           ├── document_client.py   # Document handling
│           └── lakebase_client.py   # Lakebase PostgreSQL client
├── scripts/                # Setup scripts (KA, MAS creation)
└── notebooks/              # Databricks notebooks
```

## Key Decisions Made

1. **Single Genie Space**: User prefers ONE Genie Space with all tables, not multiple spaces
2. **ML Risk Scores**: `gold_ml_risk_scores` is the source of truth for risk scores (batch scored via ML model)
3. **No Genie Analytics Tab**: Removed - AI Assistant (MAS) is a superset of that functionality
4. **Streaming Status Indicators**: Attempted but reverted - caused app render failures. Using synchronous MAS flow for now.

## CLI Commands

```bash
# Sync app to workspace
cd /Users/amir.lyall/s2pDABs/app
databricks sync . /Workspace/Users/amir.lyall@databricks.com/s2p-control-tower/app --profile fe-vm-classic-stable --watch=false

# Deploy app
databricks apps deploy s2p-control-tower --source-code-path /Workspace/Users/amir.lyall@databricks.com/s2p-control-tower/app --profile fe-vm-classic-stable

# Check app logs
databricks apps logs s2p-control-tower --profile fe-vm-classic-stable

# Get app status
databricks apps get s2p-control-tower --profile fe-vm-classic-stable
```

## Recent Changes (April 2026)

- Added AI Assistant tab with Multi-Agent Supervisor integration
- Added visualizations (charts, tables) for analytics queries in AI Assistant
- Updated Genie Space to include `gold_ml_risk_scores` table
- Removed standalone Genie Analytics tab (redundant with AI Assistant)
- Added Supervisor Agent and Model Traces to Databricks Resources section
- Added AI Assistant to Quick Actions

## Known Issues

- Streaming status indicators (real-time progress) caused app render failures - reverted to synchronous flow
- MAS queries can take 15-30 seconds due to LLM processing overhead (not SQL execution time)

## Databricks Profile

Use profile `fe-vm-classic-stable` for CLI commands:
```
[fe-vm-classic-stable]
host      = https://fevm-classic-stable-yjf2bi.cloud.databricks.com
auth_type = databricks-cli
```
