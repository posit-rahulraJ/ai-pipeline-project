
"""
Agent recovery policy.

The LLM can recommend an action, but this module
independently decides whether that action is permitted.
"""

# Only explicitly approved corrections are allowed here.
APPROVED_CORRECTIONS = {
    "NULL_AMOUNT": {
        "action": "SET_DEFAULT_AMOUNT",
        "default_amount": 500
    }
}

MIN_CONFIDENCE = 95


def evaluate_recovery_policy(record, requested_action, confidence):
    """
    Validate an AI-proposed recovery action.

    Returns:
        {
            "approved": bool,
            "reason": str,
            "corrected_record": dict or None
        }
    """

    if not isinstance(record, dict):
        return {
            "approved": False,
            "reason": "Invalid record format.",
            "corrected_record": None
        }

    error_type = record.get("error_type")

    # Check whether this error type is allowlisted.
    correction_rule = APPROVED_CORRECTIONS.get(error_type)

    if correction_rule is None:
        return {
            "approved": False,
            "reason": "This error type is not approved for auto-healing.",
            "corrected_record": None
        }

    # Check whether the requested action is permitted.
    if requested_action != correction_rule["action"]:
        return {
            "approved": False,
            "reason": "Requested action is not permitted for this error.",
            "corrected_record": None
        }

    # Verify the actual data condition.
    if record.get("amount") is not None:
        return {
            "approved": False,
            "reason": "Amount is not NULL. Default correction is not applicable.",
            "corrected_record": None
        }

    # Validate confidence format and threshold.
    if (
        isinstance(confidence, bool)
        or not isinstance(confidence, (int, float))
        or not 0 <= confidence <= 100
    ):
        return {
            "approved": False,
            "reason": "Invalid confidence score.",
            "corrected_record": None
        }

    if confidence < MIN_CONFIDENCE:
        return {
            "approved": False,
            "reason": "Confidence is below the required threshold.",
            "corrected_record": None
        }

    # Application controls the correction value.
    corrected_record = {
        key: value
        for key, value in record.items()
        if key != "error_type"
    }

    corrected_record["amount"] = correction_rule["default_amount"]

    return {
        "approved": True,
        "reason": "Approved predefined NULL_AMOUNT correction.",
        "corrected_record": corrected_record
    }
