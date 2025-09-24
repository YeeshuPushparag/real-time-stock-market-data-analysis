from kafka import KafkaProducer
import yfinance as yf
import json
import time
import datetime

# Kafka server details
BOOTSTRAP_SERVER = "<your-ip>:9092"
TOPIC_NAME = "stock_ticks"

# Initialize Kafka producer
producer = KafkaProducer(
    bootstrap_servers=[BOOTSTRAP_SERVER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Choose stock symbols (can be extended to more)
symbols = ["AAPL", "MSFT", "TSLA", "AMZN"]

print("Starting yfinance producer...")

while True:
    for symbol in symbols:
        ticker = yf.Ticker(symbol)
        data = ticker.history(period="1d", interval="1m")  # latest 1-min data
        if not data.empty:
            latest = data.tail(1).iloc[0]
            message = {
                "symbol": symbol,
                "timestamp": str(datetime.datetime.now()),
                "open": round(float(latest["Open"]), 2),
                "high": round(float(latest["High"]), 2),
                "low": round(float(latest["Low"]), 2),
                "close": round(float(latest["Close"]), 2),
                "volume": int(latest["Volume"])
            }
            producer.send(TOPIC_NAME, message)
            print(f"Sent: {message}")
    producer.flush()
    time.sleep(60)  # fetch every 1 minute