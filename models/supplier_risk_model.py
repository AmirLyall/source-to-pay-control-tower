"""
Supplier Risk Scoring Model for S2P Control Tower

This model scores supplier risk based on historical performance metrics.
Deployed to Databricks Model Serving for real-time inference.

This is a reusable model class - registration is done via the notebook
notebooks/03_register_ml_model.py
"""
import mlflow
import pandas as pd
import numpy as np
from mlflow.models.signature import infer_signature


class SupplierRiskModel(mlflow.pyfunc.PythonModel):
    """
    Supplier Risk Scoring Model

    Input: supplier_id, on_time_delivery_pct, quality_score, invoice_accuracy_pct,
           payment_terms_days, contract_compliance_pct

    Output: risk_score (0-100), risk_tier (Low/Medium/High), risk_factors[]
    """

    def __init__(self):
        # Risk weights for different factors
        self.weights = {
            'on_time_delivery': 0.25,
            'quality': 0.25,
            'invoice_accuracy': 0.20,
            'payment_terms': 0.10,
            'contract_compliance': 0.20
        }

        # Risk thresholds
        self.thresholds = {
            'low': 30,
            'medium': 60
        }

    def predict(self, context, model_input):
        """Score supplier risk"""
        if isinstance(model_input, pd.DataFrame):
            results = []
            for _, row in model_input.iterrows():
                result = self._score_supplier(row.to_dict())
                results.append(result)
            return pd.DataFrame(results)
        else:
            # Single prediction
            return self._score_supplier(model_input)

    def _score_supplier(self, inputs: dict) -> dict:
        """Calculate risk score for a single supplier"""
        risk_factors = []
        component_scores = {}

        # On-time delivery score (higher is better, invert for risk)
        otd = inputs.get('on_time_delivery_pct', 95)
        otd_risk = max(0, 100 - otd)
        component_scores['on_time_delivery'] = otd_risk
        if otd < 90:
            risk_factors.append(f"Low on-time delivery: {otd:.1f}%")

        # Quality score (higher is better, invert for risk)
        quality = inputs.get('quality_score', 95)
        quality_risk = max(0, 100 - quality)
        component_scores['quality'] = quality_risk
        if quality < 90:
            risk_factors.append(f"Quality concerns: {quality:.1f}%")

        # Invoice accuracy (higher is better, invert for risk)
        inv_acc = inputs.get('invoice_accuracy_pct', 98)
        inv_risk = max(0, 100 - inv_acc) * 2  # Weight invoice errors higher
        component_scores['invoice_accuracy'] = min(100, inv_risk)
        if inv_acc < 95:
            risk_factors.append(f"Invoice accuracy issues: {inv_acc:.1f}%")

        # Payment terms risk (longer terms = higher risk)
        terms = inputs.get('payment_terms_days', 30)
        terms_risk = min(100, max(0, (terms - 30) * 2))  # 30 days is baseline
        component_scores['payment_terms'] = terms_risk
        if terms > 45:
            risk_factors.append(f"Extended payment terms: {terms} days")

        # Contract compliance (higher is better, invert for risk)
        compliance = inputs.get('contract_compliance_pct', 95)
        compliance_risk = max(0, 100 - compliance) * 1.5
        component_scores['contract_compliance'] = min(100, compliance_risk)
        if compliance < 90:
            risk_factors.append(f"Contract compliance: {compliance:.1f}%")

        # Calculate weighted risk score
        risk_score = sum(
            component_scores[k] * self.weights[k]
            for k in self.weights
        )

        # Ensure score is within bounds
        risk_score = min(100, max(0, risk_score))

        # Determine risk tier
        if risk_score < self.thresholds['low']:
            risk_tier = 'Low'
        elif risk_score < self.thresholds['medium']:
            risk_tier = 'Medium'
        else:
            risk_tier = 'High'

        # If no specific factors, add general assessment
        if not risk_factors:
            risk_factors.append("No significant risk factors identified")

        # Calculate confidence based on data completeness (all fields present = higher confidence)
        data_points = sum(1 for k in ['on_time_delivery_pct', 'quality_score', 'invoice_accuracy_pct',
                                       'payment_terms_days', 'contract_compliance_pct'] if k in inputs)
        confidence = 0.70 + (data_points * 0.06)  # 70% base + 6% per field = max 100%

        return {
            'supplier_id': inputs.get('supplier_id', 'Unknown'),
            'risk_score': round(risk_score, 1),
            'risk_tier': risk_tier,
            'risk_factors': risk_factors,
            'component_scores': component_scores,
            'confidence': round(confidence, 2)
        }
