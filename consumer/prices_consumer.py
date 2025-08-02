from kafka import KafkaConsumer
import json
import psycopg2
from collections import deque
from typing import List, Optional


# --- SMA Helper ---
def calculate_sma(prices: List[float], window: int) -> Optional[float]:
    if len(prices) < window:
        return None
    return sum(prices[-window:]) / window

    
def main():
    TOPIC = 'crypto_prices'
    SYMBOL = "BTCUSDT"
    SMA_WINDOW = 5  # Simple Moving Average window size

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers='localhost:9092',
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )

    # conn = psycopg2.connect("dbname=crypto user=postgres password=postgres")
    # cursor = conn.cursor()

    # cursor.execute('''CREATE TABLE IF NOT EXISTS prices (
    #     symbol TEXT,
    #     price NUMERIC,
    #     timestamp TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
    # )''')
    # conn.commit()

    price_history = deque(maxlen=SMA_WINDOW)

    for message in consumer:
        data = message.value
        symbol = data['symbol']
        price = float(data['price'])
        # cursor.execute("INSERT INTO prices (symbol, price) VALUES (%s, %s)", (symbol, price))
        # conn.commit()
        print(f"Stored: {symbol} = {price}")

        price_history.append(price)
        sma = calculate_sma(list(price_history), SMA_WINDOW)

        if sma:
            print(f"[{symbol}] Price: {price:.2f}, SMA({SMA_WINDOW}): {sma:.2f}")
        else:
            print(f"[{symbol}] Price: {price:.2f} (waiting for enough data for SMA)")


if __name__ == "__main__":
    main()
    # cursor.close()
    # conn.close()  # Close the database connection