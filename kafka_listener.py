import os
from dotenv import load_dotenv
from confluent_kafka import Consumer, KafkaException, KafkaError

load_dotenv()

BOOTSTRAP_SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
TOPIC = os.environ["KAFKA_TOPIC"]
GROUP_ID = os.environ["KAFKA_GROUP_ID"]
SASL_USERNAME = os.environ["KAFKA_SASL_USERNAME"]
SASL_PASSWORD = os.environ["KAFKA_SASL_PASSWORD"]

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": SASL_USERNAME,
    "sasl.password": SASL_PASSWORD,
})

consumer.subscribe([TOPIC])

print(f"Listening for messages on topic '{TOPIC}'...")

try:
    while True:
        msg = consumer.poll(timeout=1.0)

        if msg is None:
            continue

        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                print(f"End of partition: {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")
            else:
                raise KafkaException(msg.error())
        else:
            print(f"Topic: {msg.topic()} | Partition: {msg.partition()} | Offset: {msg.offset()}")
            print(f"Key:   {msg.key().decode('utf-8') if msg.key() else None}")
            print(f"Value: {msg.value().decode('utf-8')}")
            print("-" * 50)

except KeyboardInterrupt:
    print("\nStopping consumer...")
finally:
    consumer.close()
