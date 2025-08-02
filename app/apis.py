from fastapi import FastAPI
import psycopg2

app = FastAPI()

@app.get("/prices")
def get_prices():
    conn = psycopg2.connect("dbname=crypto user=postgres password=postgres")
    cursor = conn.cursor()
    cursor.execute("SELECT * FROM prices ORDER BY timestamp DESC LIMIT 10")
    rows = cursor.fetchall()
    return rows