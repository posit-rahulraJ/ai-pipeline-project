
from ai_agent import run_data_quality_agent
from agent_policy import evaluate_recovery_policy


def investigate_and_evaluate(record):

    print("\n========== AI AGENT INVESTIGATION ==========")

    # Step 1: Ask Gemini to investigate the invalid record
    agent_result = run_data_quality_agent(record)

    print("\nAI AGENT RESULT:")
    print(agent_result)

    # Step 2: Extract the agent's recommendation
    requested_action = agent_result["requested_action"]
    confidence = agent_result["confidence"]

    print("\n========== RECOVERY POLICY CHECK ==========")

    # Step 3: Independently evaluate the recommendation
    policy_result = evaluate_recovery_policy(
        record=record,
        requested_action=requested_action,
        confidence=confidence
    )

    print("\nPOLICY RESULT:")
    print(policy_result)

    # Step 4: Return the final decision
    if policy_result["approved"]:

        return {
            "status": "APPROVED",
            "agent_result": agent_result,
            "policy_result": policy_result,
            "corrected_record": policy_result["corrected_record"]
        }

    return {
        "status": "MANUAL_REVIEW",
        "agent_result": agent_result,
        "policy_result": policy_result,
        "corrected_record": None
    }
