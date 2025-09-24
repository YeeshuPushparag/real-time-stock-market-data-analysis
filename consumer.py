from kafka import KafkaConsumer
import json

BOOTSTRAP_SERVER = "<your-ip>:9092"
TOPIC_NAME = "stock_ticks"

consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=[BOOTSTRAP_SERVER],
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="yfinance-consumer",
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)


print("Listening for stock ticks...")
for message in consumer:
    print(f"Received: {message.value}")