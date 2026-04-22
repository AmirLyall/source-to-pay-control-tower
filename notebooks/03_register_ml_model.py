# Databricks notebook source
# MAGIC %md
# MAGIC # Register Supplier Risk Model to Unity Catalog
# MAGIC
# MAGIC This notebook registers the SupplierRiskModel to Unity Catalog for use with Model Serving.
# MAGIC
# MAGIC **Prerequisites:**
# MAGIC - Unity Catalog operational schema must exist
# MAGIC - MLflow tracking configured

# COMMAND ----------

# MAGIC %md
# MAGIC ## Install Dependencies

# COMMAND ----------

# MAGIC %pip install mlflow
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parameters

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catalog Name")
dbutils.widgets.text("operational_schema", "s2p_operational", "Operational Schema Name")
dbutils.widgets.text("model_name", "supplier_risk_scorer", "Model Name")

catalog = dbutils.widgets.get("catalog")
operational_schema = dbutils.widgets.get("operational_schema")
model_name_base = dbutils.widgets.get("model_name")

# Use workspace default catalog if not specified
if not catalog:
    catalog = spark.sql("SELECT current_catalog()").collect()[0][0]

# Full model name in Unity Catalog
full_model_name = f"{catalog}.{operational_schema}.{model_name_base}"

print(f"Registering model: {full_model_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup MLflow for Unity Catalog

# COMMAND ----------

import mlflow
import pandas as pd
import numpy as np
from mlflow.models.signature import infer_signature

# Set MLflow tracking to Databricks
mlflow.set_tracking_uri("databricks")
mlflow.set_registry_uri("databricks-uc")

# Get current user for experiment name
current_user = dbutils.notebook.entry_point.getDbutils().notebook().getContext().userName().get()
experiment_name = f"/Users/{current_user}/s2p_supplier_risk_models"

mlflow.set_experiment(experiment_name)
print(f"MLflow experiment: {experiment_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Define the Model Class
# MAGIC
# MAGIC We define the model inline to ensure it's properly captured by MLflow.

# COMMAND ----------

class SupplierRiskModel(mlflow.pyfunc.PythonModel):
    """
    Supplier Risk Scoring Model

    Input: supplier_id, on_time_delivery_pct, quality_score, invoice_accuracy_pct,
           payment_terms_days, contract_compliance_pct

    Output: risk_score (0-100), risk_tier (Low/Medium/High), risk_factors[]
    """

    def __init__(self):
        self.weights = {
            'on_time_delivery': 0.25,
            'quality': 0.25,
            'invoice_accuracy': 0.20,
            'payment_terms': 0.10,
            'contract_compliance': 0.20
        }
        self.thresholds = {'low': 30, 'medium': 60}

    def predict(self, context, model_input):
        if isinstance(model_input, pd.DataFrame):
            results = []
            for _, row in model_input.iterrows():
                result = self._score_supplier(row.to_dict())
                results.append(result)
            return pd.DataFrame(results)
        else:
            return self._score_supplier(model_input)

    def _score_supplier(self, inputs: dict) -> dict:
        risk_factors = []
        component_scores = {}

        # On-time delivery
        otd = inputs.get('on_time_delivery_pct', 95)
        otd_risk = max(0, 100 - otd)
        component_scores['on_time_delivery'] = otd_risk
        if otd < 90:
            risk_factors.append(f"Low on-time delivery: {otd:.1f}%")

        # Quality score
        quality = inputs.get('quality_score', 95)
        quality_risk = max(0, 100 - quality)
        component_scores['quality'] = quality_risk
        if quality < 90:
            risk_factors.append(f"Quality concerns: {quality:.1f}%")

        # Invoice accuracy
        inv_acc = inputs.get('invoice_accuracy_pct', 98)
        inv_risk = max(0, 100 - inv_acc) * 2
        component_scores['invoice_accuracy'] = min(100, inv_risk)
        if inv_acc < 95:
            risk_factors.append(f"Invoice accuracy issues: {inv_acc:.1f}%")

        # Payment terms
        terms = inputs.get('payment_terms_days', 30)
        terms_risk = min(100, max(0, (terms - 30) * 2))
        component_scores['payment_terms'] = terms_risk
        if terms > 45:
            risk_factors.append(f"Extended payment terms: {terms} days")

        # Contract compliance
        compliance = inputs.get('contract_compliance_pct', 95)
        compliance_risk = max(0, 100 - compliance) * 1.5
        component_scores['contract_compliance'] = min(100, compliance_risk)
        if compliance < 90:
            risk_factors.append(f"Contract compliance: {compliance:.1f}%")

        # Calculate weighted risk score
        risk_score = sum(component_scores[k] * self.weights[k] for k in self.weights)
        risk_score = min(100, max(0, risk_score))

        # Determine risk tier
        if risk_score < self.thresholds['low']:
            risk_tier = 'Low'
        elif risk_score < self.thresholds['medium']:
            risk_tier = 'Medium'
        else:
            risk_tier = 'High'

        if not risk_factors:
            risk_factors.append("No significant risk factors identified")

        data_points = sum(1 for k in ['on_time_delivery_pct', 'quality_score', 'invoice_accuracy_pct',
                                       'payment_terms_days', 'contract_compliance_pct'] if k in inputs)
        confidence = 0.70 + (data_points * 0.06)

        return {
            'supplier_id': inputs.get('supplier_id', 'Unknown'),
            'risk_score': round(risk_score, 1),
            'risk_tier': risk_tier,
            'risk_factors': risk_factors,
            'component_scores': component_scores,
            'confidence': round(confidence, 2)
        }

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create Sample Input/Output for Signature

# COMMAND ----------

# Sample input for model signature
sample_input = pd.DataFrame([{
    'supplier_id': 'SUP-0001',
    'on_time_delivery_pct': 92.5,
    'quality_score': 88.0,
    'invoice_accuracy_pct': 96.5,
    'payment_terms_days': 45,
    'contract_compliance_pct': 91.0
}])

# Create model and get sample output
model = SupplierRiskModel()
sample_output = model.predict(None, sample_input)

print("Sample input:")
print(sample_input.to_string())
print("\nSample output:")
print(sample_output.to_string())

# Infer signature
signature = infer_signature(sample_input, sample_output)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Register Model to Unity Catalog

# COMMAND ----------

with mlflow.start_run(run_name="supplier_risk_model_registration"):
    # Log the model
    mlflow.pyfunc.log_model(
        artifact_path="model",
        python_model=model,
        signature=signature,
        registered_model_name=full_model_name,
        pip_requirements=["pandas", "numpy"]
    )

    # Log parameters
    mlflow.log_params({
        "model_type": "rule_based_risk_scorer",
        "version": "1.0",
        "weights": str(model.weights),
        "thresholds": str(model.thresholds)
    })

    print(f"\nModel registered successfully: {full_model_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify Registration

# COMMAND ----------

from mlflow import MlflowClient

client = MlflowClient()

# Get the latest version
versions = client.search_model_versions(f"name='{full_model_name}'")
if versions:
    latest = max(versions, key=lambda x: int(x.version))
    print(f"Latest model version: {latest.version}")
    print(f"Status: {latest.status}")
    print(f"Run ID: {latest.run_id}")
else:
    print("No model versions found")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Next Steps
# MAGIC
# MAGIC 1. Create a Model Serving endpoint:
# MAGIC    - Go to Machine Learning > Serving
# MAGIC    - Create endpoint with name: `supplier-risk-scorer`
# MAGIC    - Select model: `{catalog}.{operational_schema}.supplier_risk_scorer`
# MAGIC
# MAGIC 2. Grant the app service principal CAN_QUERY permission on the endpoint
# MAGIC
# MAGIC 3. Test the endpoint:
# MAGIC ```python
# MAGIC import requests
# MAGIC response = requests.post(
# MAGIC     f"{workspace_url}/serving-endpoints/supplier-risk-scorer/invocations",
# MAGIC     json={"dataframe_records": [{"supplier_id": "SUP-0001", "on_time_delivery_pct": 85}]},
# MAGIC     headers={"Authorization": f"Bearer {token}"}
# MAGIC )
# MAGIC ```

# COMMAND ----------

print("\n" + "=" * 60)
print("Model Registration Complete!")
print("=" * 60)
print(f"\nModel: {full_model_name}")
print(f"Experiment: {experiment_name}")
print("\nTo create a serving endpoint, use the Databricks UI or SDK.")
