import json
import mysql.connector
from kafka import KafkaProducer
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

conn = mysql.connector.connect(
    host="localhost",
    user="sparkuser",
    password="spark123",
    database="ecommerce"
)

cursor = conn.cursor(dictionary=True)

cursor.execute("""
SELECT *
FROM error_records
WHERE error_type='NULL_AMOUNT'
AND order_id NOT IN
(
    SELECT order_id
    FROM reprocessed_orders
)
""")

rows = cursor.fetchall()

for row in rows:

    fixed_record = {
        "order_id": row["order_id"],
        "user_id": row["user_id"],
        "product": row["product"],
        "amount": 500,
        "timestamp": row["timestamp"]
    }

    producer.send(
        "reprocess_topic",
        fixed_record
    )

    print("REPROCESSED:", fixed_record)

producer.flush()

cursor.close()
conn.close()
