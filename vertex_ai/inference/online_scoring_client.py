"""
Vertex AI Online Prediction Client
- Low-latency (<50ms) client for scoring transactions in real-time
- Used by Cloud Dataflow DoFns or Payment Authorization Gateways
"""

from typing import Dict, Any

try:
    from google.cloud import aiplatform
    AIPLATFORM_AVAILABLE = True
except ImportError:
    AIPLATFORM_AVAILABLE = False


class VertexFraudScoringClient:
    def __init__(self, project_id: str, region: str, endpoint_id: str):
        self.project_id = project_id
        self.region = region
        self.endpoint_id = endpoint_id

        if AIPLATFORM_AVAILABLE:
            try:
                aiplatform.init(project=project_id, location=region)
                self.endpoint = aiplatform.Endpoint(endpoint_name=endpoint_id)
            except Exception:
                self.endpoint = None
        else:
            self.endpoint = None

    def predict_fraud_score(self, features: Dict[str, Any]) -> float:
        """
        Takes raw transaction & customer behavioral features and returns
        fraud probability between 0.0 and 1.0.
        """
        # Feature order matching training signature:
        # [amount, is_international, is_online, is_atm, lifetime_tx_count, avg_tx_amount, stddev_tx_amount, intl_tx_ratio]
        instance = [
            float(features.get("amount", 0.0)),
            1 if features.get("is_international") else 0,
            1 if features.get("channel") == "ONLINE" else 0,
            1 if features.get("channel") == "ATM" else 0,
            int(features.get("lifetime_tx_count", 1)),
            float(features.get("avg_tx_amount", features.get("amount", 0.0))),
            float(features.get("stddev_tx_amount", 0.0)),
            float(features.get("intl_tx_ratio", 0.0))
        ]

        if self.endpoint:
            try:
                response = self.endpoint.predict(instances=[instance])
                # XGBoost predict_proba output
                prediction = response.predictions[0]
                return float(prediction[1] if isinstance(prediction, list) else prediction)
            except Exception as e:
                print(f"Vertex AI Endpoint call failed ({e}), using fallback rules.")

        # Fallback local fast heuristic if endpoint is offline or in local dev
        score = 0.05
        if features.get("amount", 0.0) > 8000:
            score += 0.45
        if features.get("is_international"):
            score += 0.30
        if features.get("channel") == "ONLINE" and features.get("amount", 0.0) > 2000:
            score += 0.15
        return min(0.99, score)


if __name__ == "__main__":
    client = VertexFraudScoringClient(
        project_id="bank-data-platform-prod",
        region="us-central1",
        endpoint_id="banking-fraud-realtime-endpoint"
    )

    test_tx = {
        "amount": 9450.00,
        "is_international": True,
        "channel": "ONLINE",
        "lifetime_tx_count": 12,
        "avg_tx_amount": 150.0,
        "stddev_tx_amount": 45.0,
        "intl_tx_ratio": 0.8
    }

    score = client.predict_fraud_score(test_tx)
    print(f"Test Transaction: ${test_tx['amount']:.2f} (Intl: {test_tx['is_international']})")
    print(f"Calculated Fraud Probability Score: {score:.4f} -> Action: {'BLOCK & INVESTIGATE' if score >= 0.70 else 'APPROVE'}")
