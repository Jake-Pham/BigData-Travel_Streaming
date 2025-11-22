from kafka import KafkaProducer
import json

KAFKA_SERVER = "192.168.1.105:9092"
TOPIC = "tourism_stream"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def send_to_kafka(data):
    producer.send(TOPIC, data)
    producer.flush()
    print("✔ Sent to Kafka:", data["title"])
