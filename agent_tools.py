
"""
Tools available to the AI Data Quality Agent.

These functions investigate records and retrieve
business rules and historical incident information.
"""

import os
import mysql.connector
from dotenv import load_dotenv

load_dotenv()

# --------------------------------------------------
# Tool 1: Inspect invalid record
# --------------------------------------------------

def inspect_error(record):
    """
    Inspect an invalid record and return relevant details.
    """

    if not isinstance(record, dict):
        return {
            "success": False,
            "message": "Invalid record format."
        }

    required_fields = [
        "order_id",
        "error_type"
    ]

    missing_fields = [
        field for field in required_fields
        if field not in record
    ]

    if missing_fields:
        return {
            "success": False,
            "message": "Required fields are missing.",
            "missing_fields": missing_fields
        }

    return {
        "success": True,
        "order_id": record.get("order_id"),
        "error_type": record.get("error_type"),
        "product": record.get("product"),
        "amount": record.get("amount"),
        "timestamp": record.get("timestamp"),
        "message": "Record inspected successfully."
    }


# --------------------------------------------------
# Tool 2: Check validation rules
# --------------------------------------------------

VALIDATION_RULES = {

    "NULL_AMOUNT": {
        "description": "Order amount is missing.",
        "condition": "amount IS NULL",
        "allowed_action": "SET_DEFAULT_AMOUNT",
        "auto_healing_allowed": True,
        "default_amount": 500
    },

    "INVALID_AMOUNT": {
        "description": "Order amount must be greater than zero.",
        "condition": "amount <= 0",
        "allowed_action": "MANUAL_REVIEW",
        "auto_healing_allowed": False
    },

    "EMPTY_PRODUCT": {
        "description": "Product name is missing or empty.",
        "condition": "product IS NULL OR product = ''",
        "allowed_action": "MANUAL_REVIEW",
        "auto_healing_allowed": False
    },

    "FUTURE_TIMESTAMP": {
        "description": "Order timestamp is in the future.",
        "condition": "timestamp > current time",
        "allowed_action": "MANUAL_REVIEW",
        "auto_healing_allowed": False
    },

    "NULL_TIMESTAMP": {
        "description": "Order timestamp is missing or invalid.",
        "condition": "timestamp IS NULL OR cannot be parsed",
        "allowed_action": "MANUAL_REVIEW",
        "auto_healing_allowed": False
    },

    "DUPLICATE_ORDER": {
        "description": "An order with the same order ID already exists.",
        "condition": "order_id already exists",
        "allowed_action": "DUPLICATE_HANDLING",
        "auto_healing_allowed": False
    }
}


def check_validation_rules(error_type):
    """
    Retrieve the business rule for an error type.
    """

    rule = VALIDATION_RULES.get(error_type)

    if rule is None:
        return {
            "success": False,
            "message": "Unknown error type."
        }

    return {
        "success": True,
        "error_type": error_type,
        "rule": rule
    }


# --------------------------------------------------
# Tool 3: Get historical error information
# --------------------------------------------------

def get_error_history(error_type):
    """
    Retrieve incident counts and currently unresolved
    records for a particular error type.

    Database credentials are read from environment variables.
    """

    required_env = [
        "DB_HOST",
        "DB_USER",
        "DB_PASSWORD",
        "DB_NAME"
    ]

    missing_env = [
        key for key in required_env
        if not os.getenv(key)
    ]

    if missing_env:
        return {
            "success": False,
            "message": "Database configuration is missing.",
            "missing_variables": missing_env
        }

    conn = None
    cursor = None

    try:
        conn = mysql.connector.connect(
            host=os.getenv("DB_HOST"),
            user=os.getenv("DB_USER"),
            password=os.getenv("DB_PASSWORD"),
            database=os.getenv("DB_NAME"),
            use_pure=True
        )

        cursor = conn.cursor(dictionary=True)

        # Historical incident count
        cursor.execute(
            """
            SELECT COALESCE(SUM(error_count), 0) AS total_incidents
            FROM pipeline_incidents
            WHERE error_type = %s
            """,
            (error_type,)
        )

        incident_result = cursor.fetchone()

        # Currently unresolved examples
        cursor.execute(
            """
            SELECT order_id, amount, timestamp
            FROM error_records
            WHERE error_type = %s
            LIMIT 5
            """,
            (error_type,)
        )

        unresolved_records = cursor.fetchall()

        cursor.execute(
            """
            SELECT COUNT(*) AS total_unresolved
            FROM error_records
            WHERE error_type = %s
            """,
            (error_type,)
            )

        unresolved_count = cursor.fetchone()["total_unresolved"]

        return {
            "success": True,
            "error_type": error_type,
            "total_incidents": int(incident_result["total_incidents"] or 0),
            "currently_unresolved_count": unresolved_count,
            "unresolved_examples": unresolved_records
            }
    except mysql.connector.Error as e:
        return {
        "success": False,
        "message": "Unable to retrieve error history from MySQL.",
        "mysql_error_code": e.errno,
        "mysql_error_details": e.msg
        }

    finally:
        if cursor is not None:
            cursor.close()

        if conn is not None and conn.is_connected():
            conn.close()
