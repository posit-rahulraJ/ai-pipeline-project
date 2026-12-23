from unittest.mock import Mock, patch
from ai_agent import generate_content_with_retry

# Create a fake Gemini client
client = Mock()

# Simulate a 429 rate-limit error
rate_limit_error = Exception("429 RESOURCE_EXHAUSTED")
rate_limit_error.code = 429

# First API call fails, second API call succeeds
client.models.generate_content.side_effect = [
    rate_limit_error,
    "SUCCESS"
]

# Mock sleep so the test doesn't actually wait
with patch("ai_agent.time.sleep") as mock_sleep:

    response = generate_content_with_retry(
        client,
        "test-model",
        [],
        None,
        max_retries=3
    )

# Print results
print("Response:", response)

# Actual number of API calls
print("Gemini API calls:", client.models.generate_content.call_count)

# Check how many times retry waiting happened
print("Sleep calls:", mock_sleep.call_count)
