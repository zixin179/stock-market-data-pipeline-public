import time
import json
import requests
from kafka import KafkaProducer

API_KEY =" YOUR API KEY!! " #ENTER YOUR FINNHUB API KEY
base_url = "https://finnhub.io/api/v1/quote"  #from finnhub official api documentation
SYMBOLS = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA"]  # List of stock symbols to fetch data for

producer = KafkaProducer(
    bootstrap_servers ="localhost:29092",
    value_serializer = lambda v: json.dumps(v).encode('utf-8') 
        #json.dumps() converts a Python object into a JSON string 
        #automatically convert your Python message into bytes before sending it to Kafka
)
#KafkaProducer is a class that allows you to send messages to a Kafka topic.
def fetch(symbol):
    url = f"{base_url}?symbol={symbol}&token={API_KEY}"
    try:
        response = requests.get(url)
        response.raise_for_status()  # Raise an exception for HTTP errors

        """ print("Status:", response.status_code)
        print("Content-Type:", response.headers.get("Content-Type"))
        print("Body:", response.text[:300]) """
        
        data = response.json()
        data['symbol'] = symbol  # the data column does not contain the symbol
        data['fetched_at'] = int(time.time())
        return data 
    except Exception as e:
        print(f"Error fetching data for {symbol}: {e}")
        return None


while True:
    for symbol in SYMBOLS:
        quote = fetch(symbol)
        if quote:
            producer.send('stock-quotes', value=quote)
            print(f"Sent data for {symbol}: {quote}")
            time.sleep(6)  # Sleep for 6 seconds to avoid hitting the API rate limit 




