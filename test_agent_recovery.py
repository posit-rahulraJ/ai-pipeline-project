
from agent_recovery import investigate_and_evaluate


sample_record = {
    "order_id": "RECOVERY_TEST_001",
    "user_id": 10,
    "product": "Laptop",
    "amount": None,
    "timestamp": "2026-12-19 10:30:00",
    "error_type": "NULL_AMOUNT"
}


print("\nSTARTING AGENT + POLICY INTEGRATION TEST")

result = investigate_and_evaluate(sample_record)

print("\n========== FINAL RECOVERY DECISION ==========")
print(result)

assert result["status"] == "APPROVED"

assert result["corrected_record"]["amount"] == 500

assert "error_type" not in result["corrected_record"]

print("\nAGENT + POLICY INTEGRATION TEST PASSED!")
