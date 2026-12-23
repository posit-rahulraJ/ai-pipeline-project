from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    "dead_letter_topic",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

print("DLQ Consumer Started...")

count = 0

for message in consumer:

    data = message.value

    count += 1

    print("\n====================")
    print("DLQ RECORD RECEIVED")
    print("====================")
    print(data)
    print("Total DLQ Records Seen:", count)
