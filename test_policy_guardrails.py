
from agent_policy import evaluate_recovery_policy


test_cases = [
    {
        "name": "Invalid amount error",
        "record": {
            "order_id": "TEST_001",
            "amount": -100,
            "error_type": "INVALID_AMOUNT"
        },
        "action": "SET_DEFAULT_AMOUNT",
        "confidence": 100
    },
    {
        "name": "Wrong requested action",
        "record": {
            "order_id": "TEST_002",
            "amount": None,
            "error_type": "NULL_AMOUNT"
        },
        "action": "DELETE_ORDER",
        "confidence": 100
    },
    {
        "name": "Low confidence",
        "record": {
            "order_id": "TEST_003",
            "amount": None,
            "error_type": "NULL_AMOUNT"
        },
        "action": "SET_DEFAULT_AMOUNT",
        "confidence": 80
    },
    {
        "name": "Amount is not actually missing",
        "record": {
            "order_id": "TEST_004",
            "amount": 250,
            "error_type": "NULL_AMOUNT"
        },
        "action": "SET_DEFAULT_AMOUNT",
        "confidence": 100
    }
]


print("\nTESTING RECOVERY POLICY GUARDRAILS")

for test in test_cases:

    result = evaluate_recovery_policy(
        record=test["record"],
        requested_action=test["action"],
        confidence=test["confidence"]
    )

    print(f"\nTEST: {test['name']}")
    print("APPROVED:", result["approved"])
    print("REASON:", result["reason"])

    assert result["approved"] is False, (
        f"Guardrail failed: {test['name']}"
    )


print("\nALL GUARDRAIL TESTS PASSED!")
