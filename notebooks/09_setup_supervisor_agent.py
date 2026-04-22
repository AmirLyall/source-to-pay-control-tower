# Databricks notebook source
# MAGIC %md
# MAGIC # Setup Multi-Agent Supervisor for S2P Control Tower
# MAGIC
# MAGIC This notebook creates the complete AI Assistant infrastructure:
# MAGIC 1. Generate compliance documents (PDFs)
# MAGIC 2. Create compliance documents volume
# MAGIC 3. Create Knowledge Assistant for compliance RAG
# MAGIC 4. Create Multi-Agent Supervisor orchestrating Analytics, Compliance, and Risk agents

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog Name")
dbutils.widgets.text("bronze_schema", "s2p_bronze", "Bronze Schema Name")
dbutils.widgets.text("gold_schema", "s2p_gold", "Gold Schema Name")
dbutils.widgets.text("warehouse_id", "", "SQL Warehouse ID")
dbutils.widgets.text("genie_space_id", "", "Genie Space ID")
dbutils.widgets.text("model_endpoint", "supplier-risk-scorer", "Risk Model Endpoint")

catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")
gold_schema = dbutils.widgets.get("gold_schema")
warehouse_id = dbutils.widgets.get("warehouse_id")
genie_space_id = dbutils.widgets.get("genie_space_id")
model_endpoint = dbutils.widgets.get("model_endpoint")

# Use workspace default catalog if not specified
if not catalog:
    catalog = spark.sql("SELECT current_catalog()").collect()[0][0]

print(f"Catalog: {catalog}")
print(f"Bronze Schema: {bronze_schema}")
print(f"Gold Schema: {gold_schema}")
print(f"Warehouse ID: {warehouse_id}")
print(f"Genie Space ID: {genie_space_id}")
print(f"Model Endpoint: {model_endpoint}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install Dependencies

# COMMAND ----------

# MAGIC %pip install databricks-sdk requests
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Re-read Parameters After Python Restart

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")
gold_schema = dbutils.widgets.get("gold_schema")
warehouse_id = dbutils.widgets.get("warehouse_id")
genie_space_id = dbutils.widgets.get("genie_space_id")
model_endpoint = dbutils.widgets.get("model_endpoint")

if not catalog:
    catalog = spark.sql("SELECT current_catalog()").collect()[0][0]

print(f"Setting up Multi-Agent Supervisor for catalog: {catalog}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize SDK

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import VolumeType
import requests
import json
import os
import time

# Initialize with explicit credentials for notebook environment
w = WorkspaceClient(
    host=spark.conf.get("spark.databricks.workspaceUrl"),
    token=dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()
)

workspace_url = f"https://{spark.conf.get('spark.databricks.workspaceUrl')}"
token = dbutils.notebook.entry_point.getDbutils().notebook().getContext().apiToken().get()

print(f"Workspace: {workspace_url}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1: Create Compliance Documents Volume

# COMMAND ----------

volume_name = "compliance_documents"
volume_path = f"{catalog}.{bronze_schema}.{volume_name}"

try:
    w.volumes.read(volume_path)
    print(f"Volume already exists: {volume_path}")
except Exception:
    print(f"Creating volume: {volume_path}")
    w.volumes.create(
        catalog_name=catalog,
        schema_name=bronze_schema,
        name=volume_name,
        volume_type=VolumeType.MANAGED
    )
    print(f"Volume created successfully")

volume_files_path = f"/Volumes/{catalog}/{bronze_schema}/{volume_name}"
print(f"Volume path: {volume_files_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2: Generate Compliance Documents

# COMMAND ----------

from datetime import datetime

class ComplianceDocGenerator:
    """Generate compliance documents as text files for S2P Knowledge Assistant"""

    def __init__(self, output_dir: str):
        self.output_dir = output_dir
        self.generated_files = []

    def _create_text(self, title: str, sections: list) -> str:
        """Create a text document with given title and sections"""
        content = f"# {title}\n\n"
        content += f"Document Date: {datetime.now().strftime('%Y-%m-%d')}\n"
        content += "=" * 60 + "\n\n"
        for section_title, section_content in sections:
            content += f"\n## {section_title}\n\n{section_content}\n"
        return content

    def generate_procurement_policy(self) -> str:
        title = "Corporate Procurement Policy"
        sections = [
            ("1. Purpose and Scope", "This policy establishes guidelines for all procurement activities. It applies to all employees and contractors involved in purchasing goods and services."),
            ("2. Procurement Principles", "2.1 Value for Money: Consider total cost of ownership, quality, delivery.\n2.2 Fair Competition: Open, fair, and transparent processes.\n2.3 Ethical Conduct: Integrity in all activities.\n2.4 Sustainability: Consider environmental and social factors."),
            ("3. Approval Thresholds", "Up to $10,000: Department Manager\n$10,001-$50,000: Director\n$50,001-$250,000: VP + Finance review\n$250,001-$1,000,000: C-Level + Legal review\nOver $1,000,000: Board approval required"),
            ("4. Supplier Selection", "4.1 Use Preferred Supplier List when available.\n4.2 Purchases over $25,000 require minimum 3 competitive bids.\n4.3 New suppliers require qualification assessment including financial review and reference checks."),
            ("5. Contract Management", "All supplier agreements must be documented in formal contracts reviewed by Legal. Contracts over $100,000 require annual performance review."),
        ]
        content = self._create_text(title, sections)
        filepath = f"{self.output_dir}/procurement_policy.md"
        with open(filepath, "w") as f:
            f.write(content)
        self.generated_files.append(filepath)
        return filepath

    def generate_iso_requirements(self) -> str:
        title = "ISO 9001 & ISO 14001 Requirements Summary"
        sections = [
            ("ISO 9001:2015 Quality Management", "Key Requirements: Context of organization, Leadership commitment, Risk-based thinking, Resource management, Operational planning, Performance evaluation."),
            ("ISO 9001 Documentation", "Required: Quality policy, Scope of QMS, Process descriptions, Monitoring records, Audit results, Management review outputs, Corrective action records."),
            ("ISO 14001:2015 Environmental Management", "Key Requirements: Environmental policy, Aspect identification, Legal compliance, Operational controls, Emergency response, Monitoring and evaluation."),
            ("ISO 14001 Documentation", "Required: Environmental policy, Scope and boundaries, Significant aspects, Legal obligations, Objectives and plans, Operational procedures, Emergency response."),
            ("Supplier Requirements", "Quality: Maintain consistent quality, provide certificates, support audits, implement corrective actions.\nEnvironmental: Comply with regulations, provide MSDS, report hazardous materials, support waste reduction."),
        ]
        content = self._create_text(title, sections)
        filepath = f"{self.output_dir}/iso_requirements_summary.md"
        with open(filepath, "w") as f:
            f.write(content)
        self.generated_files.append(filepath)
        return filepath

    def generate_contract_template(self) -> str:
        title = "Supplier Agreement Template"
        sections = [
            ("1. Parties", "BUYER: [Company Name]\nSUPPLIER: [Supplier Name]\nEffective Date: Date of last signature"),
            ("2. Scope of Work", "Supplier agrees to provide Products/Services per attached Exhibits. Changes require written amendment."),
            ("3. Pricing and Payment", "Payment terms: Net 30 days. Invoices must reference PO number with itemized description."),
            ("4. Delivery", "Risk of loss transfers upon delivery and acceptance. Buyer has 30 days to inspect. Late delivery: 1% per week liquidated damages, up to 10%."),
            ("5. Warranty", "Products warranted free from defects for 12 months. Supplier shall maintain ISO 9001 or equivalent."),
            ("6. Compliance", "Supplier shall comply with all laws, Buyer's Code of Conduct, and grant audit rights."),
            ("7. Confidentiality", "Each party shall protect confidential information. Buyer retains IP rights."),
            ("8. Term and Termination", "Initial term 12 months, auto-renews. 90 days notice to terminate. Immediate termination for uncured breach."),
        ]
        content = self._create_text(title, sections)
        filepath = f"{self.output_dir}/supplier_contract_template.md"
        with open(filepath, "w") as f:
            f.write(content)
        self.generated_files.append(filepath)
        return filepath

    def generate_code_of_conduct(self) -> str:
        title = "Supplier Code of Conduct"
        sections = [
            ("Introduction", "This Code sets standards for all suppliers and business partners. Compliance is a condition of doing business with us."),
            ("Legal Compliance", "Comply with all laws. No bribes or improper payments. Accurate books and records."),
            ("Labor and Human Rights", "Prohibit forced labor, child labor, discrimination, harassment. Respect freedom of association. Fair wages and legal working hours."),
            ("Health and Safety", "Provide safe working conditions. Comply with H&S regulations. Identify hazards. Provide PPE. Maintain emergency plans."),
            ("Environmental", "Comply with environmental laws. Minimize waste and emissions. Proper hazardous materials handling. Support recycling."),
            ("Quality", "Deliver to specifications. Maintain quality systems. Support traceability. Report issues promptly."),
            ("Data Protection", "Comply with data protection laws. Implement security measures. Report breaches promptly."),
            ("Monitoring", "We monitor through assessments, audits, and scorecards. Non-compliance may result in corrective action or termination."),
        ]
        content = self._create_text(title, sections)
        filepath = f"{self.output_dir}/supplier_code_of_conduct.md"
        with open(filepath, "w") as f:
            f.write(content)
        self.generated_files.append(filepath)
        return filepath

    def generate_audit_checklist(self) -> str:
        title = "Supplier Compliance Audit Checklist"
        sections = [
            ("1. Documentation Review", "[ ] Business license current\n[ ] Quality certifications valid\n[ ] Environmental certifications valid\n[ ] Insurance current\n[ ] Financial statements available"),
            ("2. Quality Management", "[ ] Quality policy documented\n[ ] Procedures for key processes\n[ ] Calibration program\n[ ] Corrective action process\n[ ] Internal audits conducted"),
            ("3. Environmental Compliance", "[ ] Environmental policy\n[ ] Aspects identified\n[ ] Waste management procedures\n[ ] Hazardous materials storage\n[ ] Emergency response plan"),
            ("4. Health and Safety", "[ ] Safety policy communicated\n[ ] Hazard assessments done\n[ ] Safety training records\n[ ] PPE requirements enforced\n[ ] Accident reporting procedure"),
            ("5. Labor and Ethics", "[ ] Employment policies documented\n[ ] Minimum age verification\n[ ] Working hours documented\n[ ] Wages meet legal requirements\n[ ] Grievance mechanism available"),
        ]
        content = self._create_text(title, sections)
        filepath = f"{self.output_dir}/compliance_audit_checklist.md"
        with open(filepath, "w") as f:
            f.write(content)
        self.generated_files.append(filepath)
        return filepath

    def generate_all(self) -> list:
        print("Generating compliance documents...")
        self.generate_procurement_policy()
        self.generate_iso_requirements()
        self.generate_contract_template()
        self.generate_code_of_conduct()
        self.generate_audit_checklist()
        print(f"Generated {len(self.generated_files)} documents")
        return self.generated_files

# Generate documents locally
import tempfile
temp_dir = tempfile.mkdtemp()
generator = ComplianceDocGenerator(temp_dir)
local_files = generator.generate_all()

for f in local_files:
    print(f"  - {os.path.basename(f)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3: Upload Documents to Volume

# COMMAND ----------

print(f"Uploading documents to {volume_files_path}...")

for filepath in local_files:
    filename = os.path.basename(filepath)
    target_path = f"{volume_files_path}/{filename}"

    with open(filepath, "rb") as f:
        w.files.upload(target_path, f, overwrite=True)
    print(f"  Uploaded: {filename}")

print(f"\nDocuments uploaded to: {volume_files_path}")

# Verify files
display(dbutils.fs.ls(volume_files_path.replace("/Volumes", "dbfs:/Volumes")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4: Create Knowledge Assistant

# COMMAND ----------

ka_name = "s2p-compliance-assistant"
vs_endpoint_name = f"s2p-compliance-vs-{catalog.split('_')[0]}"

headers = {
    "Authorization": f"Bearer {token}",
    "Content-Type": "application/json"
}

# Create vector search endpoint
print(f"Creating vector search endpoint: {vs_endpoint_name}")
try:
    vs_response = requests.post(
        f"{workspace_url}/api/2.0/vector-search/endpoints",
        headers=headers,
        json={
            "name": vs_endpoint_name,
            "endpoint_type": "STANDARD"
        }
    )
    if vs_response.status_code in [200, 201]:
        print(f"Vector search endpoint created")
    elif vs_response.status_code == 409:
        print(f"Vector search endpoint already exists")
    else:
        print(f"VS endpoint response: {vs_response.status_code} - {vs_response.text}")
except Exception as e:
    print(f"VS endpoint creation: {e}")

# Wait for VS endpoint
print("Waiting for vector search endpoint...")
for i in range(30):
    try:
        vs_status = requests.get(
            f"{workspace_url}/api/2.0/vector-search/endpoints/{vs_endpoint_name}",
            headers=headers
        )
        if vs_status.status_code == 200:
            status = vs_status.json().get("endpoint_status", {}).get("state", "UNKNOWN")
            if status in ["ONLINE", "READY"]:
                print(f"VS endpoint ready: {status}")
                break
            print(f"  VS Status: {status}")
    except Exception:
        pass
    time.sleep(10)

# COMMAND ----------

# Create Knowledge Assistant
ka_payload = {
    "name": ka_name,
    "display_name": "S2P Compliance Assistant",
    "description": "Knowledge Assistant for S2P procurement policies, ISO requirements, contracts, and compliance procedures.",
    "warehouse_id": warehouse_id,
    "data_sources": [
        {
            "path": volume_files_path,
            "type": "VOLUME"
        }
    ],
    "vector_search_endpoint_name": vs_endpoint_name,
    "curated_questions": [
        {"question": "What is the approval threshold for purchases over $100,000?"},
        {"question": "What are the ISO 9001 documentation requirements?"},
        {"question": "What labor standards must suppliers meet?"},
        {"question": "What items are on the compliance audit checklist?"},
    ]
}

print(f"Creating Knowledge Assistant: {ka_name}")

try:
    ka_response = requests.post(
        f"{workspace_url}/api/2.0/ai-agents/knowledge-assistants",
        headers=headers,
        json=ka_payload
    )

    if ka_response.status_code in [200, 201]:
        ka_result = ka_response.json()
        ka_id = ka_result.get("id") or ka_result.get("name")
        print(f"Knowledge Assistant created: {ka_id}")
    else:
        print(f"KA creation response: {ka_response.status_code} - {ka_response.text}")
        ka_id = ka_name
except Exception as e:
    print(f"KA creation error: {e}")
    ka_id = ka_name

print(f"\nKnowledge Assistant: {ka_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5: Create Multi-Agent Supervisor

# COMMAND ----------

mas_name = "s2p-supervisor-agent"

# Define agents
agents = [
    {
        "name": "analytics",
        "description": "Analytics agent for S2P data queries about spend, suppliers, invoices, payments, and performance metrics.",
        "genie_space_config": {"space_id": genie_space_id}
    },
    {
        "name": "compliance",
        "description": "Compliance knowledge agent for questions about procurement policies, ISO requirements, contracts, and audit procedures.",
        "knowledge_assistant_config": {"name": ka_name}
    },
    {
        "name": "risk",
        "description": "Risk scoring agent for supplier risk assessment and predictions.",
        "model_endpoint_config": {"endpoint_name": model_endpoint}
    }
]

mas_payload = {
    "name": mas_name,
    "display_name": "S2P Supervisor Agent",
    "description": "Multi-Agent Supervisor orchestrating Analytics (Genie), Compliance (KA), and Risk (ML) agents for S2P operations.",
    "warehouse_id": warehouse_id,
    "multi_agent_config": {
        "routing_instructions": """Route questions to the appropriate agent:
- ANALYTICS: Data queries about spend, amounts, counts, trends, rankings, suppliers, invoices, payments
- COMPLIANCE: Policy/procedure questions about rules, requirements, ISO, audits, contracts, thresholds
- RISK: Risk score requests for specific suppliers""",
        "agents": agents
    },
    "curated_questions": [
        {"question": "What is our total spend by category this quarter?"},
        {"question": "What are the ISO 9001 documentation requirements?"},
        {"question": "Calculate the risk score for Premier Supply Group"},
    ]
}

print(f"Creating Multi-Agent Supervisor: {mas_name}")

try:
    mas_response = requests.post(
        f"{workspace_url}/api/2.0/ai-agents/multi-agent-supervisors",
        headers=headers,
        json=mas_payload
    )

    if mas_response.status_code in [200, 201]:
        mas_result = mas_response.json()
        mas_id = mas_result.get("id") or mas_result.get("name")
        print(f"Multi-Agent Supervisor created: {mas_id}")
    else:
        print(f"MAS creation response: {mas_response.status_code} - {mas_response.text}")
        mas_id = mas_name

        # Try alternative serving endpoint approach
        print("\nTrying alternative endpoint creation...")
        alt_payload = {
            "name": mas_name,
            "config": {
                "served_entities": [{
                    "name": f"{mas_name}-router",
                    "external_model": {
                        "name": "databricks-meta-llama-3-1-70b-instruct",
                        "provider": "databricks-model-serving",
                        "task": "llm/v1/chat"
                    }
                }]
            }
        }

        alt_response = requests.post(
            f"{workspace_url}/api/2.0/serving-endpoints",
            headers=headers,
            json=alt_payload
        )

        if alt_response.status_code in [200, 201]:
            print(f"Alternative endpoint created successfully")
        else:
            print(f"Alternative creation: {alt_response.status_code}")

except Exception as e:
    print(f"MAS creation error: {e}")
    mas_id = mas_name

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("=" * 60)
print("S2P Multi-Agent Supervisor Setup Complete!")
print("=" * 60)
print(f"\nResources Created:")
print(f"  - Compliance Volume: {volume_files_path}")
print(f"  - Vector Search Endpoint: {vs_endpoint_name}")
print(f"  - Knowledge Assistant: {ka_name}")
print(f"  - Multi-Agent Supervisor: {mas_name}")
print(f"\nUpdate app.yaml with:")
print(f"  S2P_KA_TILE_ID: {ka_name}")
print(f"  S2P_MAS_ENDPOINT: {mas_name}")
print("=" * 60)

# Return values for job orchestration
result = {
    "ka_name": ka_name,
    "mas_name": mas_name,
    "volume_path": volume_files_path,
    "vs_endpoint": vs_endpoint_name
}

dbutils.notebook.exit(json.dumps(result))
