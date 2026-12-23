from agent_recovery import investigate_and_evaluate

import boto3
from pyspark.sql import SparkSession
from pyspark.sql.types import *
import mysql.connector
from pyspark.sql import functions
from kafka import KafkaProducer
import json
import os
from dotenv import load_dotenv

load_dotenv()


s3 = boto3.client("s3")

BUCKET_NAME = "ai-pipeline-storage-rahul"
# --------------------------------------------------
# Spark Session
# --------------------------------------------------

spark = SparkSession.builder \
    .appName("KafkaToMySQL") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


dlq_producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

reprocess_producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# --------------------------------------------------
# Schema
# --------------------------------------------------

schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("user_id", IntegerType(), True),
    StructField("product", StringType(), True),
    StructField("amount", IntegerType(), True),
    StructField("timestamp", StringType(), True)
])

# --------------------------------------------------
# Read Kafka Stream
# --------------------------------------------------

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option(
        "subscribe",
        "orders_topic"
    ) \
    .option(
        "startingOffsets",
        "earliest"
    ) \
    .load()
from pyspark.sql.functions import (
    from_json,
    col,
    when,
    to_timestamp,
    current_timestamp
)

json_df = df.selectExpr("CAST(value AS STRING)")

parsed_json = json_df.select(
    from_json(col("value"), schema).alias("data")
)

parsed_df = parsed_json.select("data.*")

parsed_df = parsed_df.withColumn(
    "ts",
    to_timestamp(col("timestamp"))
)



quality_df = parsed_df.withColumn(
    "error_type",
    when(col("amount").isNull(), "NULL_AMOUNT")
    .when(col("amount") <= 0, "INVALID_AMOUNT")
    .when(col("timestamp").isNull(), "NULL_TIMESTAMP")
    .when(
        col("product").isNull() |
        (col("product") == ""),
        "EMPTY_PRODUCT"
    )
    .when(
        col("ts") > current_timestamp(),
        "FUTURE_TIMESTAMP"
    )
)




print("INVALID COUNT TEST")
valid_df = quality_df.filter(
    col("error_type").isNull()
)

invalid_df = quality_df.filter(
    col("error_type").isNotNull()
)
"""
invalid_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .start()
"""

# --------------------------------------------------
# Metrics
# --------------------------------------------------

def calculate_metrics():

    conn = mysql.connector.connect(
        host=os.getenv("DB_HOST", "localhost"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_NAME", "ecommerce"),
        use_pure=True
    )
    cursor = conn.cursor()

    cursor.execute("SELECT COUNT(*) FROM orders")
    valid_records = cursor.fetchone()[0]

    cursor.execute("SELECT COUNT(*) FROM error_records")
    invalid_records = cursor.fetchone()[0]

    total_records = valid_records + invalid_records

    if total_records == 0:
        quality_score = 0
    else:
        quality_score = (
            valid_records /
            total_records
        ) * 100

    if quality_score >= 95:
        pipeline_status = "HEALTHY"

    elif quality_score >= 80:
        pipeline_status = "WARNING"

    else:
        pipeline_status = "CRITICAL"


    cursor.execute("DELETE FROM metrics")

    cursor.execute(
        """
        INSERT INTO metrics
        (
            valid_records,
            invalid_records,
            total_records,
            quality_score,
            pipeline_status
        )
        VALUES (%s,%s,%s,%s,%s)
        """,
        (
            valid_records,
            invalid_records,
            total_records,
            quality_score,
            pipeline_status
        )
    )

    conn.commit()

    print(
        f"Metrics Updated | "
        f"Valid={valid_records} "
        f"Invalid={invalid_records} "
        f"Score={quality_score:.2f}%"
    )

    cursor.close()
    conn.close()

# --------------------------------------------------
# Write Valid Records
# --------------------------------------------------

def write_to_mysql(batch_df, batch_id):

    print("WRITE_TO_MYSQL CALLED, BATCH =", batch_id)
    rows = batch_df.collect()

    if not rows:
        return

    conn = mysql.connector.connect(
    host=os.getenv("DB_HOST", "localhost"),
    user=os.getenv("DB_USER"),
    password=os.getenv("DB_PASSWORD"),
    database=os.getenv("DB_NAME", "ecommerce"),
    use_pure=True
    )

    cursor = conn.cursor()

    for row in rows:

        # Check if order already exists

        print(
         "PROCESSING ORDER:",
            row.order_id
           )

        cursor.execute(
            """
            SELECT COUNT(*)
            FROM orders
            WHERE order_id = %s
            """,
            (row.order_id,)
        )

        exists = cursor.fetchone()[0]

        # Duplicate Found

        if exists > 0:

            cursor.execute(
                """
                INSERT INTO duplicate_records
                (
                    order_id
                )
                VALUES (%s)
                """,
                (row.order_id,)
            )

            cursor.execute(
                """
                INSERT INTO error_records
            (
                    error_type,
                    order_id,
                user_id,
                  product,
                amount,
                timestamp
            )
            VALUES (%s,%s,%s,%s,%s,%s)
            """,
            (
                    "DUPLICATE_ORDER",
                    row.order_id,
                    row.user_id,
                    row.product,
                    str(row.amount),
                    row.timestamp
            )
        )

            print("DUPLICATE_ORDER:", row.order_id)

            continue
        # New Record
        cursor.execute(
            """
            SELECT COUNT(*)
            FROM error_records
             WHERE order_id = %s
            """,
            (row.order_id,)
        )





        was_error = cursor.fetchone()[0]
        print(
         "WAS_ERROR =",
          was_error,
          "ORDER =",
           row.order_id
             )
        cursor.execute(
            """
            INSERT INTO orders
            (
                order_id,
                user_id,
                product,
                amount,
                timestamp
            )
            VALUES (%s,%s,%s,%s,%s)
            """,
            (
               row.order_id,
               row.user_id,
               row.product,
               row.amount,
               row.timestamp
            )
         )

        if was_error > 0:

            cursor.execute(
            """
            INSERT INTO reprocessed_orders
            (
            order_id
            )
            VALUES (%s)
            """,
            (row.order_id,)
            )


            cursor.execute(
            """
            DELETE FROM error_records
            WHERE order_id = %s
            """,
            (row.order_id,)
            )



            print(
            "REPROCESSED SUCCESS:",
            row.order_id
            )








    conn.commit()

    calculate_metrics()

    cursor.close()
    conn.close()

    print(f"Batch {batch_id} inserted.")



def backup_to_s3(record):

    file_name = (
        f"backups/errors/"
        f"{record['order_id']}.json"
    )

    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=file_name,
        Body=json.dumps(record)
    )

    print(
    f"AWS BACKUP SUCCESS: {record['order_id']}"
    )



def generate_recommendation(error_type):

    if error_type == "NULL_AMOUNT":
        return "Amount is missing. Suggested amount = 500."

    elif error_type == "INVALID_AMOUNT":
        return "Amount must be greater than 0."

    elif error_type == "EMPTY_PRODUCT":
        return "Product name is missing."

    elif error_type == "FUTURE_TIMESTAMP":
        return "Timestamp is in the future. Verify event time."

    elif error_type == "DUPLICATE_ORDER":
        return "Duplicate order detected. Ignore duplicate."

    else:
        return "Manual review required."














def show_invalid_records(batch_df, batch_id):

    print("SHOW_INVALID_RECORDS CALLED, BATCH =", batch_id)

    rows = batch_df.collect()

    if not rows:
        return

    conn = mysql.connector.connect(
        host=os.getenv("DB_HOST", "localhost"),
        user=os.getenv("DB_USER"),
        password=os.getenv("DB_PASSWORD"),
        database=os.getenv("DB_NAME", "ecommerce"),
        use_pure=True
    )

    cursor = conn.cursor()
    pending_reprocess_messages = []
    try:

        for row in rows:

            try:

                record = {
                    "order_id": row.order_id,
                    "user_id": row.user_id,
                    "product": row.product,
                    "amount": row.amount,
                    "timestamp": str(row.timestamp),
                    "error_type": row.error_type
                }

                print("\n================================")
                print("PROCESSING INVALID ORDER:", row.order_id)
                print("ERROR TYPE:", row.error_type)
                print("================================")

                # --------------------------------
                # 1. Check duplicate invalid record
                # --------------------------------

                cursor.execute(
                    """
                    SELECT COUNT(*)
                    FROM error_records
                    WHERE order_id = %s
                    """,
                    (row.order_id,)
                )

                exists = cursor.fetchone()[0]

                if exists > 0:

                    print("DUPLICATE INVALID RECORD:", row.order_id)

                    cursor.execute(
                        """
                        INSERT INTO duplicate_records (order_id)
                        VALUES (%s)
                        """,
                        (row.order_id,)
                    )

                    dlq_producer.send(
                        "dead_letter_topic",
                        {
                            **record,
                            "error_type": "DUPLICATE_ORDER"
                        }
                    )

                    dlq_producer.flush()

                    continue

                # --------------------------------
                # 2. AI Agent + Recovery Policy
                # --------------------------------

                try:

                    recovery_result = investigate_and_evaluate(record)

                    agent_result = recovery_result["agent_result"]

                    recommendation = agent_result["recommendation"]
                    root_cause = agent_result["root_cause"]
                    confidence = agent_result["confidence"]

                    can_auto_heal = (
                        recovery_result["status"] == "APPROVED"
                    )

                except Exception as agent_error:

                    print("AI AGENT FAILURE:", agent_error)

                    recovery_result = {
                        "status": "MANUAL_REVIEW",
                        "corrected_record": None
                    }

                    recommendation = (
                        "AI investigation failed. Manual review required."
                    )

                    root_cause = "AI agent investigation failed."
                    confidence = 0
                    can_auto_heal = False

                print("\n========== RECOVERY DECISION ==========")
                print("STATUS:", recovery_result["status"])
                print("RECOMMENDATION:", recommendation)
                print("CONFIDENCE:", confidence)
                print("POLICY APPROVED:", can_auto_heal)
                print("=======================================")

                # --------------------------------
                # 3. Store AI recommendation
                # --------------------------------

                cursor.execute(
                    """
                    INSERT INTO ai_recommendations
                    (
                        order_id,
                        error_type,
                        recommendation,
                        root_cause,
                        confidence,
                        can_auto_heal
                    )
                    VALUES (%s,%s,%s,%s,%s,%s)
                    """,
                    (
                        row.order_id,
                        row.error_type,
                        recommendation,
                        root_cause,
                        confidence,
                        can_auto_heal
                    )
                )

                # --------------------------------
                # 4. Record pipeline incident
                # --------------------------------

                cursor.execute(
                    """
                    INSERT INTO pipeline_incidents
                    (
                        error_type,
                        error_count
                    )
                    VALUES (%s,%s)
                    """,
                    (row.error_type, 1)
                )

                # --------------------------------
                # 5. Store original invalid record
                # --------------------------------

                cursor.execute(
                    """
                    INSERT INTO error_records
                    (
                        error_type,
                        order_id,
                        user_id,
                        product,
                        amount,
                        timestamp
                    )
                    VALUES (%s,%s,%s,%s,%s,%s)
                    """,
                    (
                        row.error_type,
                        row.order_id,
                        row.user_id,
                        row.product,
                        str(row.amount),
                        str(row.timestamp)
                    )
                )

                # --------------------------------
                # 6. Backup original record to S3
                # --------------------------------

                backup_to_s3(record)

                # --------------------------------
                # 7. Approved recovery
                # --------------------------------

                if can_auto_heal:

                    corrected_record = recovery_result[
                        "corrected_record"
                    ]

                    print(
                        "POLICY APPROVED. SENDING TO REPROCESS:",
                        row.order_id
                    )

                    pending_reprocess_messages.append(corrected_record)

                    print(
                      "REPROCESS MESSAGE QUEUED:",
                       row.order_id
                     )

                # --------------------------------
                # 8. Manual review
                # --------------------------------

                else:

                    print(
                        "MANUAL REVIEW REQUIRED:",
                        row.order_id
                    )

                    dlq_producer.send(
                        "dead_letter_topic",
                        record
                    )

                    dlq_producer.flush()

            except Exception as e:

                print("===================================")
                print("INVALID STREAM ERROR")
                print("ORDER ID:", row.order_id)
                print("ERROR TYPE:", row.error_type)
                print("EXCEPTION:", e)
                print("===================================")

# --------------------------------
# Commit MySQL transaction first
# --------------------------------

        conn.commit()

        print("MYSQL TRANSACTION COMMITTED")

# --------------------------------
# Publish approved records to Kafka
# --------------------------------

        for corrected_record in pending_reprocess_messages:
            try:

                reprocess_producer.send(
            "reprocess_topic",
            corrected_record
        )

                reprocess_producer.flush()

                print(
            "REPROCESS MESSAGE SENT:",
            corrected_record["order_id"]
        )

            except Exception as e:

                print(
            "REPROCESS PUBLISH FAILED:",
            corrected_record["order_id"],
            e
        )
    finally:

        cursor.close()
        conn.close()

    try:
        calculate_metrics()

    except Exception as e:
        print("METRICS ERROR:", e)

    print(f"Invalid Batch {batch_id} inserted.")
























# --------------------------------------------------
# Write Invalid Records
# --------------------------------------------------
# --------------------------------------------------
# Reprocess Stream
# --------------------------------------------------

reprocess_df = spark.readStream \
    .format("kafka") \
    .option(
        "kafka.bootstrap.servers",
        "localhost:9092"
    ) \
    .option(
        "subscribe",
        "reprocess_topic"
    ) \
    .load()

reprocess_json = reprocess_df.selectExpr(
    "CAST(value AS STRING) AS value"
)

reprocess_parsed = reprocess_json.select(
    from_json(
        col("value"),
        schema
    ).alias("data")
)

reprocess_parsed_df = reprocess_parsed.select(
    "data.*"
)
 
# --------------------------------------------------
# Valid Stream
# --------------------------------------------------

query = valid_df.writeStream \
    .foreachBatch(write_to_mysql) \
    .option(
        "checkpointLocation",
        "/home/shivmanraj/ai-pipeline-project/checkpoints/orders_recovery"
    ) \
    .start()

# ------------------------------------------------
# Invalid Stream
# --------------------------------------------------

"""
invalid_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .start()
"""

invalid_query = invalid_df.writeStream \
    .foreachBatch(show_invalid_records) \
    .option(
        "checkpointLocation",
        "/home/shivmanraj/ai-pipeline-project/checkpoints/errors_recovery"
    ) \
    .start()

# --------------------------------------------------
# Reprocess Stream
# --------------------------------------------------

reprocess_query = reprocess_parsed_df.writeStream \
    .foreachBatch(write_to_mysql) \
    .option(
        "checkpointLocation",
        "/home/shivmanraj/ai-pipeline-project/checkpoints/reprocess"
    ) \
    .start()

# --------------------------------------------------
# Run
# --------------------------------------------------

query.awaitTermination()
