import os
import time
from datetime import datetime, timedelta

import psycopg2
import psycopg2.extras
import numpy as np
import pandas as pd
import schedule
from sklearn.linear_model import LinearRegression

MIN_ROWS_TO_TRAIN = 50
STARTUP_DELAY_SEC = 30
RUN_INTERVAL_MIN = 5

# Nếu bạn biết list các weather_main có thể có, có thể cố định ở đây:
KNOWN_WEATHERS = ["Clear", "Clouds", "Rain", "Drizzle", "Thunderstorm", "Snow", "Mist"]


def get_conn():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "db"),
        database=os.getenv("DB_DATABASE", "weather_db"),
        user=os.getenv("DB_USER", "postgres"),
        password=os.getenv("DB_PASSWORD", "postgres123"),
    )


def task():
    print(f">>> [Prediction] Running ML Task at {datetime.now()}...")

    try:
        with get_conn() as conn:
            # 1. Lấy dữ liệu
            query = """
                SELECT timestamp, temp, humidity, pressure, wind_speed, weather_main
                FROM weather_raw
                ORDER BY timestamp ASC
            """
            df = pd.read_sql(query, conn)

            if len(df) < MIN_ROWS_TO_TRAIN:
                print(f"   -> Not enough data to train (rows={len(df)}). Skip.")
                return

            # 2. Feature Engineering
            df["timestamp"] = pd.to_datetime(df["timestamp"])
            df["hour"] = df["timestamp"].dt.hour
            df["month"] = df["timestamp"].dt.month

            # One-Hot Encoding cho weather_main
            # Cách 1: dùng tất cả categories đã xuất hiện
            # df = pd.get_dummies(df, columns=["weather_main"], drop_first=False)

            # Cách 2 (khuyến nghị): cố định schema để không bị lệch cột giữa các lần train
            # Nếu KNOWN_WEATHERS rỗng, fallback về unique trong df
            categories = KNOWN_WEATHERS if KNOWN_WEATHERS else sorted(df["weather_main"].dropna().unique())
            df["weather_main"] = pd.Categorical(df["weather_main"], categories=categories)
            df = pd.get_dummies(df, columns=["weather_main"], drop_first=False)

            # Chuẩn bị Train
            drop_cols = ["timestamp", "temp"]
            feature_cols = [c for c in df.columns if c not in drop_cols]

            X = df[feature_cols].astype(float)
            y = df["temp"].astype(float)

            # 3. Train Model
            model = LinearRegression()
            model.fit(X, y)

            # 4. Dự báo
            now = datetime.now()
            target_time = now + timedelta(days=1)

            last_row = df.iloc[[-1]].copy()
            current_temp = float(last_row["temp"].values[0])

            # Cập nhật thời gian tương lai
            last_row["hour"] = target_time.hour
            last_row["month"] = target_time.month

            # Đảm bảo đủ cột feature (phòng khi có cột mới xuất hiện sau này)
            for col in feature_cols:
                if col not in last_row.columns:
                    last_row[col] = 0.0

            # Chỉ giữ đúng thứ tự cột
            X_future = last_row[feature_cols].astype(float)

            pred_val = float(model.predict(X_future)[0])

            # 5. Trend note
            trend_note = "Ổn định"
            if pred_val > current_temp + 0.5:
                trend_note = "Tăng"
            elif pred_val < current_temp - 0.5:
                trend_note = "Giảm"

            # 6. Lưu DB
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO weather_prediction (predicted_temp, target_time, trend_note)
                    VALUES (%s, %s, %s)
                    """,
                    (pred_val, target_time, trend_note),
                )
                conn.commit()

            print(f"   -> Forecast: {pred_val:.2f}°C (current={current_temp:.2f}°C, {trend_note})")

    except Exception as e:
        print(f">>> [Prediction] ERROR: {e}")


def main():
    print("--- ML PREDICTION SERVICE STARTED ---")
    print(f">>> Sleeping {STARTUP_DELAY_SEC}s for DB to be ready...")
    time.sleep(STARTUP_DELAY_SEC)

    # Chạy ngay 1 lần
    task()

    # Lịch chạy định kỳ
    print(f">>> Scheduling prediction every {RUN_INTERVAL_MIN} minutes.")
    schedule.every(RUN_INTERVAL_MIN).minutes.do(task)

    while True:
        try:
            schedule.run_pending()
        except Exception as e:
            print(f">>> [Scheduler] ERROR: {e}")
        time.sleep(1)


if __name__ == "__main__":
    main()