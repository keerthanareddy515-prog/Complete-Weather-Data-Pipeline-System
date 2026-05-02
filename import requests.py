import requests
import sqlite3
import pandas as pd
import schedule
import time
import logging
from datetime import datetime

# ================= CONFIG =================
API_KEY = "YOUR_OPENWEATHER_API_KEY"
CITY = "Bangalore"
BASE_URL = "http://api.openweathermap.org/data/2.5/weather"
DB_NAME = "weather_pipeline.db"

# ================= LOGGING =================
logging.basicConfig(
    filename="pipeline.log",
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

# ================= DATABASE =================
def init_db():
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS locations (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        city_name TEXT,
        country TEXT,
        lat REAL,
        lon REAL
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS weather_data (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        location_id INTEGER,
        temperature REAL,
        humidity INTEGER,
        pressure INTEGER,
        weather TEXT,
        timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
        FOREIGN KEY(location_id) REFERENCES locations(id)
    )
    """)

    cursor.execute("""
    CREATE TABLE IF NOT EXISTS alerts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        location_id INTEGER,
        alert_type TEXT,
        message TEXT,
        created_at DATETIME DEFAULT CURRENT_TIMESTAMP
    )
    """)

    conn.commit()
    conn.close()

# ================= EXTRACT =================
def fetch_weather():
    try:
        params = {
            "q": CITY,
            "appid": API_KEY,
            "units": "metric"
        }
        response = requests.get(BASE_URL, params=params)
        response.raise_for_status()
        return response.json()
    except Exception as e:
        logging.error(f"API Error: {e}")
        return None

# ================= TRANSFORM =================
def transform(data):
    try:
        return {
            "city": data["name"],
            "country": data["sys"]["country"],
            "temp": data["main"]["temp"],
            "humidity": data["main"]["humidity"],
            "pressure": data["main"]["pressure"],
            "weather": data["weather"][0]["description"],
            "lat": data["coord"]["lat"],
            "lon": data["coord"]["lon"]
        }
    except Exception as e:
        logging.error(f"Transform Error: {e}")
        return None

# ================= VALIDATION =================
def validate(data):
    if not data:
        return False
    if not (-100 < data["temp"] < 100):
        return False
    if not (0 <= data["humidity"] <= 100):
        return False
    return True

# ================= LOAD =================
def load(data):
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()

    cursor.execute("""
    INSERT INTO locations (city_name, country, lat, lon)
    VALUES (?, ?, ?, ?)
    """, (data["city"], data["country"], data["lat"], data["lon"]))

    location_id = cursor.lastrowid

    cursor.execute("""
    INSERT INTO weather_data (location_id, temperature, humidity, pressure, weather)
    VALUES (?, ?, ?, ?, ?)
    """, (location_id, data["temp"], data["humidity"], data["pressure"], data["weather"]))

    conn.commit()
    conn.close()

    return location_id

# ================= ALERT SYSTEM =================
def generate_alert(data, location_id):
    alert = None

    if data["temp"] > 35:
        alert = "High Temperature"
    elif data["temp"] < 10:
        alert = "Low Temperature"

    if alert:
        conn = sqlite3.connect(DB_NAME)
        cursor = conn.cursor()

        cursor.execute("""
        INSERT INTO alerts (location_id, alert_type, message)
        VALUES (?, ?, ?)
        """, (location_id, alert, f"{alert} detected at {datetime.now()}"))

        conn.commit()
        conn.close()

        logging.warning(alert)

# ================= REPORTING =================
def generate_report():
    conn = sqlite3.connect(DB_NAME)
    df = pd.read_sql_query("SELECT * FROM weather_data", conn)

    if not df.empty:
        report = df.describe()
        report.to_csv("weather_report.csv")
        logging.info("Report generated")

    conn.close()

# ================= MONITORING =================
def health_check():
    try:
        conn = sqlite3.connect(DB_NAME)
        conn.execute("SELECT 1")
        conn.close()
        return "Healthy"
    except:
        return "Unhealthy"

# ================= QUERY SYSTEM =================
def average_temperature():
    conn = sqlite3.connect(DB_NAME)
    cursor = conn.cursor()

    cursor.execute("SELECT AVG(temperature) FROM weather_data")
    avg = cursor.fetchone()[0]

    conn.close()
    return avg

# ================= ETL PIPELINE =================
def run_pipeline():
    logging.info("Pipeline started")

    raw = fetch_weather()
    clean = transform(raw)

    if validate(clean):
        location_id = load(clean)
        generate_alert(clean, location_id)
        generate_report()
        logging.info("Pipeline success")
    else:
        logging.error("Validation failed")

# ================= SCHEDULER =================
def start_scheduler():
    schedule.every(1).hours.do(run_pipeline)

    while True:
        schedule.run_pending()
        time.sleep(10)

# ================= MAIN =================
if __name__ == "__main__":
    init_db()

    print("Health Check:", health_check())

    # Run once immediately
    run_pipeline()

    # Show analysis
    print("Average Temperature:", average_temperature())

    # Start scheduler
    print("Scheduler started...")
    start_scheduler()