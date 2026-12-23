
from agent_tools import (
    inspect_error,
    check_validation_rules,
    get_error_history
)

# Test 1: Inspect record

record = {
    "order_id": "101",
    "user_id": 10,
    "product": "Laptop",
    "amount": None,
    "timestamp": "2026-12-19 10:30:00",
    "error_type": "NULL_AMOUNT"
}

print("\nTEST 1: INSPECT ERROR")

result = inspect_error(record)
print(result)

assert result["success"] is True
assert result["error_type"] == "NULL_AMOUNT"


# Test 2: Check validation rule

print("\nTEST 2: CHECK VALIDATION RULES")

result = check_validation_rules("NULL_AMOUNT")
print(result)

assert result["success"] is True
assert result["rule"]["auto_healing_allowed"] is True
assert result["rule"]["default_amount"] == 500


# Test 3: Unknown error

print("\nTEST 3: UNKNOWN ERROR")

result = check_validation_rules("UNKNOWN_ERROR")
print(result)

assert result["success"] is False


# Test 4: Database history

print("\nTEST 4: ERROR HISTORY")

result = get_error_history("NULL_AMOUNT")
print(result)

if result["success"]:
    print("DATABASE CONNECTION AND HISTORY TEST PASSED!")
else:
    print("DATABASE TEST NOT PASSED:", result)


print("\nALL BASIC TOOL TESTS COMPLETED!")
