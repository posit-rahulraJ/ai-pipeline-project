
"""
Gemini-powered AI Data Quality Agent.

The agent can investigate records using read-only tools.
It cannot directly modify MySQL or publish to Kafka.
"""

import os
import json

from dotenv import load_dotenv
from google import genai
from google.genai import types

from agent_tools import (
    inspect_error,
    check_validation_rules,
    get_error_history
)


load_dotenv()

API_KEY = os.getenv("GEMINI_API_KEY")
MODEL_NAME = os.getenv("GEMINI_MODEL", "gemini-2.5-flash")

if not API_KEY:
    raise ValueError("GEMINI_API_KEY is missing from .env")

client = genai.Client(api_key=API_KEY)


# --------------------------------------------------
# Tool declarations
# --------------------------------------------------

inspect_tool = types.FunctionDeclaration(
    name="inspect_error",
    description="Inspect the current invalid order record.",
    parameters_json_schema={
        "type": "object",
        "properties": {},
    }
)

rules_tool = types.FunctionDeclaration(
    name="check_validation_rules",
    description="Retrieve the business validation rule for the current error.",
    parameters_json_schema={
        "type": "object",
        "properties": {
            "error_type": {
                "type": "string",
                "description": "Error type to investigate."
            }
        },
        "required": ["error_type"]
    }
)

history_tool = types.FunctionDeclaration(
    name="get_error_history",
    description="Retrieve historical incidents and unresolved examples for the current error type.",
    parameters_json_schema={
        "type": "object",
        "properties": {
            "error_type": {
                "type": "string",
                "description": "Error type to investigate."
            }
        },
        "required": ["error_type"]
    }
)

agent_tools = types.Tool(
    function_declarations=[
        inspect_tool,
        rules_tool,
        history_tool
    ]
)



import time

def generate_content_with_retry(
    client,
    model,
    contents,
    config,
    max_retries=3
):
    for attempt in range(max_retries):
        try:
            response = client.models.generate_content(
                model=model,
                contents=contents,
                config=config
            )
            return response

        except Exception as error:
            error_code = getattr(error, "code", None)

            if error_code != 429:
                raise

            print(f"Gemini rate limit reached. Attempt {attempt + 1}")

            if attempt == max_retries - 1:
                raise

            delay = 2 * (2 ** attempt)
            print(f"Retrying after {delay} seconds...")
            time.sleep(delay)

# --------------------------------------------------
# Safe tool dispatcher
# --------------------------------------------------

def execute_agent_tool(tool_name, arguments, record):
    """
    Execute only explicitly registered, read-only tools.
    The current record and error type come from the application.
    """

    arguments = arguments or {}

    if tool_name == "inspect_error":

        if arguments:
            return {
                "success": False,
                "message": "This tool does not accept arguments."
            }

        return inspect_error(record)

    if tool_name == "check_validation_rules":

        requested_error = arguments.get("error_type")

        if requested_error != record.get("error_type"):
            return {
                "success": False,
                "message": "Cannot investigate a different error type."
            }

        return check_validation_rules(record["error_type"])

    if tool_name == "get_error_history":

        requested_error = arguments.get("error_type")

        if requested_error != record.get("error_type"):
            return {
                "success": False,
                "message": "Cannot investigate a different error type."
            }

        return get_error_history(record["error_type"])

    return {
        "success": False,
        "message": "Unknown or unauthorized tool."
    }


# --------------------------------------------------
# Agent execution
# --------------------------------------------------

def run_data_quality_agent(record, max_tool_rounds=5):

    if not isinstance(record, dict):
        raise ValueError("Record must be a dictionary.")

    if not record.get("error_type"):
        raise ValueError("Record must contain error_type.")

    prompt = f"""
You are an AI Data Quality Investigation Agent.

Your task is to investigate the supplied invalid order.

CURRENT RECORD:
{json.dumps(record, default=str)}

AVAILABLE TOOLS:
1. inspect_error
2. check_validation_rules
3. get_error_history

INSTRUCTIONS:

1. Inspect the current record.
2. Retrieve its validation rule.
3. Investigate historical errors when useful.
4. Use tool results as evidence.
5. Never invent missing business information.
6. Never modify the original record.
7. Never claim that an action has been executed.

RECOVERY RULES:

- NULL_AMOUNT:
  You may recommend SET_DEFAULT_AMOUNT.
  The application independently validates the correction.
- INVALID_AMOUNT:
  Recommend MANUAL_REVIEW.
- EMPTY_PRODUCT:
  Recommend MANUAL_REVIEW.
- FUTURE_TIMESTAMP:
  Recommend MANUAL_REVIEW.
- NULL_TIMESTAMP:
  Recommend MANUAL_REVIEW.
- DUPLICATE_ORDER:
  Recommend DUPLICATE_HANDLING.
- Unknown errors:
  Recommend MANUAL_REVIEW.

Return your final analysis as JSON only, using these fields:

{{
    "root_cause": "string",
    "recommendation": "string",
    "requested_action": "SET_DEFAULT_AMOUNT or MANUAL_REVIEW or DUPLICATE_HANDLING",
    "confidence": 0
}}

Confidence must be an integer between 0 and 100.

Remember: your recommendation is not an authorization to execute an action.
"""

    contents = [
        types.Content(
            role="user",
            parts=[
                types.Part.from_text(text=prompt)
            ]
        )
    ]

    config = types.GenerateContentConfig(
        tools=[agent_tools],
        temperature=0.1
    )

    response = generate_content_with_retry(
    client,
    MODEL_NAME,
    contents,
    config
    )

    # --------------------------------------------------
    # Manual function calling loop
    # --------------------------------------------------

    for round_number in range(max_tool_rounds):

        function_calls = response.function_calls or []

        if not function_calls:
            break

        print(f"\nAGENT TOOL ROUND: {round_number + 1}")

        # Preserve Gemini's function-call message.
        contents.append(response.candidates[0].content)

        tool_response_parts = []

        for function_call in function_calls:

            print("AGENT REQUESTED TOOL:", function_call.name)

            result = execute_agent_tool(
                tool_name=function_call.name,
                arguments=dict(function_call.args or {}),
                record=record
            )

            print("TOOL RESULT:", result)

            tool_response_parts.append(
                types.Part.from_function_response(
                    name=function_call.name,
                    response={
                        "result": result
                    }
                )
            )

        contents.append(
            types.Content(
            role="user",
            parts=tool_response_parts
            )
        )

        response = generate_content_with_retry(
          client,
          MODEL_NAME,
          contents,
          config
         )
    else:
        raise RuntimeError(
            "Agent exceeded the maximum tool-calling rounds."
        )

    # --------------------------------------------------
    # Parse final response
    # --------------------------------------------------

    final_text = response.text

    if not final_text:
        raise ValueError("Gemini returned no final analysis.")

    final_text = final_text.strip()

    if final_text.startswith("```json"):
        final_text = final_text[len("```json"):]

    if final_text.endswith("```"):
        final_text = final_text[:-3]

    result = json.loads(final_text.strip())

    required_fields = [
        "root_cause",
        "recommendation",
        "requested_action",
        "confidence"
    ]

    if not all(field in result for field in required_fields):
        raise ValueError("Agent response is missing required fields.")

    return result
