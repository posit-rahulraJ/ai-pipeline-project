
import os

from dotenv import load_dotenv

load_dotenv()

import json
from google import genai

client = genai.Client(
    api_key=os.getenv("GEMINI_API_KEY")
)

def generate_ai_recommendation(record):

    prompt = f"""
You are an AI Decision Engine for an ecommerce streaming pipeline.

Analyze ONLY the error type provided in this record.

Current Record

Order ID: {record['order_id']}
User ID: {record['user_id']}
Product: {record['product']}
Amount: {record['amount']}
Timestamp: {record['timestamp']}
Detected Error: {record['error_type']}

Business Rules:

If error_type == NULL_AMOUNT:
- The pipeline is allowed to assign a default amount of 500.
- Return can_auto_heal=true.

If error_type == EMPTY_PRODUCT:
- Product cannot be guessed.
- Return can_auto_heal=false.

If error_type == INVALID_AMOUNT:
- Never modify the amount.
- Return can_auto_heal=false.

If error_type == FUTURE_TIMESTAMP:
- Never modify timestamps.
- Return can_auto_heal=false.

Return ONLY JSON.

{{
    "root_cause":"string",
    "recommendation":"string",
    "can_auto_heal":true,
    "confidence":95
}}

Rules:

- confidence must be an INTEGER between 0 and 100.
- Never return decimal values like 1.0 or 0.95.
- Examples of valid confidence values: 35, 60, 87, 98.
- Base the confidence on your analysis.
- recommendation must be at most 25 words.
- Do not include Order ID or User ID in the recommendation.
- Return JSON only.
- Do not wrap the JSON inside ```json.
"""
    response = client.models.generate_content(
        model="gemini-2.5-flash",
        contents=prompt,
    )

    text = response.text.strip()

    # Remove markdown if Gemini returns it
    if text.startswith("```json"):
        text = text.replace("```json", "", 1)

    if text.endswith("```"):
        text = text[:-3]

    text = text.strip()

    print("========== CLEAN JSON ==========")
    print(text)
    print("===============================")

    return json.loads(text)

if __name__ == "__main__":

    sample_record = {
        "order_id": "ORD123",
        "user_id": 45,
        "product": "Laptop",
        "amount": None,
        "timestamp": "2026-06-21 10:30:00",
        "error_type": "NULL_AMOUNT"
    }

    result = generate_ai_recommendation(sample_record)

    print(result)
    print(result["recommendation"])
    print(result["confidence"])
