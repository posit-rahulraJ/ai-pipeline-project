
from agent_policy import evaluate_recovery_policy

record = {
    "order_id": "101",
    "user_id": 10,
    "product": "Laptop",
    "amount": None,
    "timestamp": "2026-12-19 10:30:00",
    "error_type": "NULL_AMOUNT"
}

result = evaluate_recovery_policy(
    record=record,
    requested_action="SET_DEFAULT_AMOUNT",
    confidence=98
)

print("POLICY RESULT:")
print(result)

assert result["approved"] is True
assert result["corrected_record"]["amount"] == 500

print("TEST PASSED!")
