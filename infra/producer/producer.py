# import necessary libraries
import time
import json
import requests
from kafka import KafkaProducer

# Define the API Key
API_KEY = "d7on5nhr01qsb7bfhr0gd7on5nhr01qsb7bfhr10"  # We can get this API key to the website finn.io
BASE_URL = "https://finnhub.io/api/v1/quote"  # Use the stock/API website and add /api/v1/quote or you can find it on API documentation
SYMBOLS = ["AAPL", "MSFT", "TSLA", "GOOGL", "AMZN"]  # Top companies of stocks


# Initial Producer
## //host.docker.internal:29092 is located on the docker-compose.yml file
# json.dumps(v) converts Python data (dict/list) → JSON string
# .encode('utf-8') converts the JSON string → bytes
producer = KafkaProducer(
    bootstrap_servers=["host.docker.internal:29092"],
    value_serializer=lambda x: json.dumps(x).encode("utf-8"),
)


# Retrieve the data
def fetch_quote(symbol):
    url = f"{BASE_URL}?symbol={symbol}&token={API_KEY}"
    try:
        response = requests.get(url, timeout=(3, 5))
        response.raise_for_status()
        data = response.json()
        data["symbol"] = symbol
        data["fetched_at"] = int(time.time())
        return data
    except Exception as e:
        print(f"Error fetching {symbol}: {e}")
        return None


# while True → keeps running forever
# loop through stocks
# fetch live API data
# send to Kafka topic
# consumers (like Spark, Flink, or DB loaders) process it
# 6 secs delay
while True:
    for symbol in SYMBOLS:
        quote = fetch_quote(symbol)
        if quote:
            print(f"Producing: {quote}")
            producer.send("stock_quotes", value=quote)
    time.sleep(6)
