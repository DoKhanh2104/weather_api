import os
import time
from datetime import datetime, timedelta

import psycopg2
import psycopg2.extras
import pandas as pd
import schedule

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "db"),
    "database": os.getenv("DB_DATABASE", "weather_db"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", "postgres123"),
}

STARTUP_DELAY_SEC = 30
RUN_INTERVAL_MIN = 5


def get_conn():
    return psycopg2.connect(**DB_CONFIG)


def task():
    print(">>> [Analysis] Calculating Stats...")
    try:
        # Lấy đúng dữ liệu 24h qua (dù sampling có thể không đều)
        now = datetime.utcnow()  # hoặc datetime.now() nếu bạn lưu theo local time
        past_24h = now - timedelta(hours=24)

        with get_conn() as conn:
            # Dùng truy vấn có điều kiện thời gian thay vì LIMIT 288
            query = """
                SELECT temp
                FROM weather_raw
                WHERE timestamp >= %s
                ORDER BY timestamp DESC
            """
            df = pd.read_sql(query, conn, params=(past_24h,))

            if df.empty:
                print("   -> Không có dữ liệu trong 24h qua. Bỏ qua.")
                return

            avg_t = float(df["temp"].mean())
            max_t = float(df["temp"].max())
            min_t = float(df["temp"].min())
            curr = float(df.iloc[0]["temp"])  # điểm mới nhất

            status = "Bình thường"
            # Quy tắc cảnh báo có thể chỉnh tùy ý
            if curr > 35:
                status = "Nắng nóng"
            elif curr < 15:
                status = "Rét đậm"
            elif curr > avg_t + 2:
                status = "Nóng hơn TB"
            elif curr < avg_t - 2:
                status = "Lạnh hơn TB"

            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO weather_stats
                        (avg_temp_24h, max_temp_24h, min_temp_24h, status_label)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (avg_t, max_t, min_t, status),
                )
                conn.commit()
            print(f"   -> Stats Saved: avg={avg_t:.2f}, max={max_t:.2f}, min={min_t:.2f}, status='{status}'")

    except Exception as e:
        print(f">>> [Analysis] Error: {e}")


def main():
    print(f">>> [Analysis] Sleeping {STARTUP_DELAY_SEC}s for DB to be ready...")
    time.sleep(STARTUP_DELAY_SEC)

    # Chạy ngay 1 lần lúc start
    task()

    # Đặt lịch chạy định kỳ
    print(f">>> [Analysis] Scheduling task every {RUN_INTERVAL_MIN} minutes.")
    schedule.every(RUN_INTERVAL_MIN).minutes.do(task)

    while True:
        try:
            schedule.run_pending()
        except Exception as e:
            # Không để crash service vì lỗi bất chợt
            print(f">>> [Analysis] Scheduler error: {e}")
        time.sleep(1)


if __name__ == "__main__":
    main()