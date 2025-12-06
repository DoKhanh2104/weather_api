import os
import time
from datetime import datetime, timedelta

import psycopg2
import psycopg2.extras
import pandas as pd
import requests
import schedule
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import uvicorn
import threading

# ========= CONFIG =========
DB_CONFIG = {
    "host": os.getenv("DB_HOST", "db"),
    "database": os.getenv("DB_DATABASE", "weather_db"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", "postgres123"),
}

API_KEY = os.getenv("OWM_API_KEY")
LAT = os.getenv("LAT")
LON = os.getenv("LON")

BACKFILL_DAYS = 90
START_BACKFILL_DATE = "2025-01-01"
REALTIME_INTERVAL_MIN = 5
BATCH_SIZE = 5000
STARTUP_DELAY_SEC = 20
MIN_ROWS_BEFORE_BACKFILL = 10


def check_env():
    missing = []
    for k, v in [("OWM_API_KEY", API_KEY), ("LAT", LAT), ("LON", LON)]:
        if not v:
            missing.append(k)
    if missing:
        raise RuntimeError(f"Missing environment variables: {', '.join(missing)}")


def get_conn():
    return psycopg2.connect(**DB_CONFIG)


START_BACKFILL_DATE = "2025-01-01"  # Cào từ đầu năm 2025


def auto_backfill():
    print(">>> [Ingestion] Checking DB for backfill condition...")
    try:
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM weather_raw")
                count = cur.fetchone()[0]

                if count >= MIN_ROWS_BEFORE_BACKFILL:
                    print(f">>> [Ingestion] DB already has {count} rows. Skip backfill.")
                    return

                print(f">>> [Ingestion] DB only has {count} rows. Backfilling from {START_BACKFILL_DATE} to today...")

                # Ngày bắt đầu cố định
                start = START_BACKFILL_DATE
                # Ngày kết thúc = hôm nay
                end = datetime.now().strftime("%Y-%m-%d")

                url = (
                    "http://archive-api.open-meteo.com/v1/archive"
                    f"?latitude={LAT}&longitude={LON}"
                    f"&start_date={start}&end_date={end}"
                    "&hourly=temperature_2m,relative_humidity_2m,"
                    "surface_pressure,wind_speed_10m,weathercode"
                    "&timezone=Asia%2FHo_Chi_Minh"
                )

                print(f">>> [Ingestion] Calling archive API: {url}")
                resp = requests.get(url, timeout=60)

                if resp.status_code != 200:
                    print(f">>> [Ingestion] Archive API error: {resp.status_code} {resp.text[:200]}")
                    return

                res = resp.json()
                if "hourly" not in res:
                    print(">>> [Ingestion] No 'hourly' key in archive response.")
                    return

                hourly = res["hourly"]
                required_keys = [
                    "time",
                    "temperature_2m",
                    "relative_humidity_2m",
                    "surface_pressure",
                    "wind_speed_10m",
                    "weathercode",
                ]
                if any(k not in hourly for k in required_keys):
                    print(">>> [Ingestion] Archive response missing required hourly keys.")
                    return

                df = pd.DataFrame(
                    {
                        "timestamp": pd.to_datetime(hourly["time"]),
                        "temp": hourly["temperature_2m"],
                        "humidity": hourly["relative_humidity_2m"],
                        "pressure": hourly["surface_pressure"],
                        "wind": hourly["wind_speed_10m"],
                        "code": hourly["weathercode"],
                    }
                )

                now = datetime.now()
                df = df[df["timestamp"] <= now]

                if df.empty:
                    print(">>> [Ingestion] No archive data to insert.")
                    return

                vals = []
                for _, r in df.iterrows():
                    w = "Clear" if r["code"] <= 3 else "Rain"
                    vals.append(
                        (
                            r["timestamp"].strftime("%Y-%m-%d %H:%M:%S"),
                            float(r["temp"]),
                            float(r["humidity"]),
                            float(r["pressure"]),
                            w,
                            float(r["wind"]),
                        )
                    )

                sql = (
                    "INSERT INTO weather_raw "
                    "(timestamp, temp, humidity, pressure, weather_main, wind_speed) "
                    "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (timestamp) DO NOTHING"
                )

                total_inserted = 0
                for i in range(0, len(vals), BATCH_SIZE):
                    batch = vals[i : i + BATCH_SIZE]
                    cur.executemany(sql, batch)
                    conn.commit()
                    total_inserted += cur.rowcount
                    print(f">>> [Ingestion] Inserted batch {i//BATCH_SIZE + 1}, rows: {len(batch)}")

                print(f">>> [Ingestion] Backfill done. Total rows attempted: {len(vals)}, inserted: {total_inserted}")

    except Exception as e:
        print(f">>> [Ingestion] Backfill error: {e}")


def job_realtime():
    try:
        if not API_KEY:
            print(">>> [Realtime] Missing OWM_API_KEY. Skipping job.")
            return

        url = (
            "https://api.openweathermap.org/data/2.5/weather"
            f"?lat={LAT}&lon={LON}&appid={API_KEY}&units=metric"
        )
        resp = requests.get(url, timeout=10)

        if resp.status_code != 200:
            print(f">>> [Realtime] API error: {resp.status_code} {resp.text[:200]}")
            return

        res = resp.json()
        main = res.get("main", {})
        wind = res.get("wind", {})
        weather_list = res.get("weather", [])

        if not main or "temp" not in main:
            print(">>> [Realtime] Invalid response: missing 'main.temp'")
            return

        temp = main["temp"]
        humidity = main.get("humidity", None)
        pressure = main.get("pressure", None)
        wind_speed = wind.get("speed", None)
        weather_main = weather_list[0]["main"] if weather_list else "Unknown"

        val = (temp, humidity, pressure, weather_main, wind_speed)

        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO weather_raw "
                    "(temp, humidity, pressure, weather_main, wind_speed) "
                    "VALUES (%s,%s,%s,%s,%s)",
                    val,
                )
                conn.commit()

        print(f">>> [Realtime] Saved: {temp}°C, {weather_main}, wind={wind_speed}")

    except Exception as e:
        print(f">>> [Realtime] Error: {e}")


def main():
    try:
        check_env()
    except Exception as e:
        # Tùy bạn: có thể raise để container crash (cho dễ debug) hoặc chỉ log warning
        print(f">>> [Startup] Environment check failed: {e}")
        # raise

    print(f">>> [Startup] Sleeping {STARTUP_DELAY_SEC}s for DB to be ready...")
    time.sleep(STARTUP_DELAY_SEC)

    auto_backfill()
    job_realtime()

    print(f">>> [Scheduler] Realtime job every {REALTIME_INTERVAL_MIN} minutes.")
    schedule.every(REALTIME_INTERVAL_MIN).minutes.do(job_realtime)

    while True:
        try:
            schedule.run_pending()
        except Exception as e:
            print(f">>> [Scheduler] Error in scheduled job: {e}")
        time.sleep(1)


# Tạo FastAPI app để expose endpoint
app = FastAPI(title="Ingestion Service API", version="1.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.post("/trigger-backfill")
def trigger_backfill():
    """Endpoint để trigger auto_backfill từ bên ngoài"""
    try:
        # Xóa dữ liệu cũ
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM weather_raw")
                conn.commit()
        
        # Gọi auto_backfill
        auto_backfill()
        
        # Kiểm tra kết quả
        with get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM weather_raw")
                count = cur.fetchone()[0]
        
        return {
            "status": "success",
            "message": f"Backfilled {count} records",
            "total_rows": count
        }
    except Exception as e:
        return {"status": "error", "message": str(e)}

def run_scheduler():
    """Chạy scheduler trong thread riêng"""
    main()

if __name__ == "__main__":
    # Chạy scheduler trong background thread
    scheduler_thread = threading.Thread(target=run_scheduler, daemon=True)
    scheduler_thread.start()
    
    # Chạy FastAPI server
    uvicorn.run(app, host="0.0.0.0", port=8001)