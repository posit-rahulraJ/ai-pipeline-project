
from ai_agent import run_data_quality_agent

sample_record = {
    "order_id": "AGENT_TEST_001",
    "user_id": 10,
    "product": "Laptop",
    "amount": None,
    "timestamp": "2026-12-19 10:30:00",
    "error_type": "NULL_AMOUNT"
}

print("\nSTARTING AI DATA QUALITY AGENT")

result = run_data_quality_agent(sample_record)

print("\n========== FINAL AGENT ANALYSIS ==========")
print(result)
print("==========================================")

assert result["requested_action"] == "SET_DEFAULT_AMOUNT"

print("\nAGENT TEST PASSED!")
