import json
import random
import time
import uuid
from pyspark.sql.functions import current_timestamp
from pyspark.sql.functions import to_timestamp

from datetime import datetime
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)
raw_producer = KafkaProducer(
    bootstrap_servers='localhost:9092'
)

products = ["Shoes", "Laptop", "Phone", "Watch", "Bag"]

# Stores last valid order for duplicate generation
last_order = None

while True:

    failure_type = random.randint(1, 7)

    # ----------------------------------
    # NORMAL RECORD
    # ----------------------------------
    if failure_type == 1:

        order = {
            "order_id": str(uuid.uuid4()),
            "user_id": random.randint(1, 100),
            "product": random.choice(products),
            "amount": random.randint(100, 5000),
            "timestamp": str(datetime.now())
        }

        last_order = order

        print("NORMAL:", order)

    # ----------------------------------
    # MISSING FIELD
    # ----------------------------------
    elif failure_type == 2:

        order = {
            "order_id": str(uuid.uuid4()),
            "user_id": random.randint(1, 100),
            "product": random.choice(products),
            "timestamp": str(datetime.now())
        }

        print("MISSING_FIELD:", order)

    # ----------------------------------
    # NULL VALUE
    # ----------------------------------
    elif failure_type == 3:

        order = {
            "order_id": str(uuid.uuid4()),
            "user_id": random.randint(1, 100),
            "product": random.choice(products),
            "amount": None,
            "timestamp": str(datetime.now())
        }

        print("NULL_VALUE:", order)
    elif failure_type == 5:

        future_date = "2035-01-01 10:00:00"

        order = {
            "order_id": str(uuid.uuid4()),
            "user_id": random.randint(1, 100),
            "product": random.choice(products),
            "amount": random.randint(100, 5000),
            "timestamp": future_date
        }

        print("FUTURE_TIMESTAMP:", order)
    elif failure_type == 6:

        order = {
        "order_id": str(uuid.uuid4()),
        "user_id": random.randint(1, 100),
        "product": random.choice(products),
        "amount": -100,
        "timestamp": str(datetime.now())
        }

        print("INVALID_AMOUNT:", order)
    elif failure_type == 7:

        order = {
        "order_id": str(uuid.uuid4()),
        "user_id": random.randint(1,100),
        "product": "",
        "amount": random.randint(100,5000),
        "timestamp": str(datetime.now())
        }

        print("EMPTY_PRODUCT:", order)
    # ----------------------------------
	    # DUPLICATE RECORD
    # ----------------------------------
    else:

        # If no previous valid order exists,
        # create a normal one first
        if last_order is None:

            order = {
                "order_id": str(uuid.uuid4()),
                "user_id": random.randint(1, 100),
                "product": random.choice(products),
                "amount": random.randint(100, 5000),
                "timestamp": str(datetime.now())
            }

            last_order = order

            print("NORMAL:", order)

        else:

            order = last_order

            print("DUPLICATE:", order)

    producer.send("orders_topic", order)

    time.sleep(2)
