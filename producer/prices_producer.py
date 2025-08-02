import json
import requests
from kafka import KafkaProducer
import time



def get_price(symbol="BTCUSDT"):
    url = f"https://api.binance.com/api/v3/ticker/price?symbol={symbol}"
    return requests.get(url).json()


def stream_prices(symbol="BTCUSDT"):
    url = f"https://api.binance.com/api/v3/ticker/price?symbol={symbol}"
    response = requests.get(url, stream=True)
    for line in response.iter_lines():
        if line:
            yield json.loads(line)


def main():
    SYMBOL = "BTCUSDT"
    TOPIC = 'crypto_prices'
    
    producer = KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    # for price in stream_prices(symbol):
    #     print(f"Producing price: {price}")
    #     producer.send(TOPIC, value=price)
    #     time.sleep(1)

    while True:
        price_data = get_price(SYMBOL)
        print(f"Producing price: {price_data}")
        producer.send(TOPIC, value=price_data)
        time.sleep(4)    


if __name__ == "__main__":
    main()
    # producer.flush()  # Ensure all messages are sent before exiting
    # producer.close()  # Close the producer connection
