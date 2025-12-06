import os
import time

import psycopg2
import psycopg2.extras
import pandas as pd
import schedule
from sklearn.cluster import KMeans

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "db"),
    "database": os.getenv("DB_DATABASE", "weather_db"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", "postgres123"),
}

STARTUP_DELAY_SEC = 30
RUN_INTERVAL_DAYS = 1
MIN_ROWS_FOR_CLUSTERING = 50
N_CLUSTERS = 3


def get_conn():
    return psycopg2.connect(**DB_CONFIG)


def task():
    print(">>> [Clustering] Running K-Means...")
    try:
        with get_conn() as conn:
            # Lấy 2000 bản ghi mới nhất
            query = """
                SELECT temp, humidity, wind_speed
                FROM weather_raw
                ORDER BY timestamp DESC
                LIMIT 2000
            """
            df = pd.read_sql(query, conn)

            if len(df) <= MIN_ROWS_FOR_CLUSTERING:
                print(f"   -> Not enough data for clustering (rows={len(df)}). Skip.")
                return

            # df hiện tại đã sort DESC: dòng 0 là mới nhất
            features = df[["temp", "humidity", "wind_speed"]]

            kmeans = KMeans(n_clusters=N_CLUSTERS, n_init=10, random_state=42)
            kmeans.fit(features)

            # Dự đoán cụm cho bản ghi mới nhất
            latest_point = features.iloc[[0]]  # DataFrame 1 dòng
            cid = int(kmeans.predict(latest_point)[0])
            center = kmeans.cluster_centers_[cid]

            # Đặt tên cụm dựa trên tâm cụm và cluster_id
            temp_c, humid_c, wind_c = center
            
            # Phân loại dựa trên cluster_id và đặc điểm
            if cid == 0:
                if temp_c > 30:
                    desc = "Nóng khô"
                elif temp_c < 18:
                    desc = "Lạnh khô"
                else:
                    desc = "Ôn hòa khô"
            elif cid == 1:
                if temp_c > 30:
                    desc = "Nóng ẩm"
                elif temp_c < 18:
                    desc = "Lạnh ẩm"
                else:
                    desc = "Ôn hòa ẩm"
            else:  # cid == 2
                if temp_c > 30:
                    desc = "Nóng gió"
                elif temp_c < 18:
                    desc = "Lạnh gió"
                else:
                    desc = "Ôn hòa gió"
            
            # Tinh chỉnh thêm theo độ ẩm và gió
            if humid_c > 85:
                desc = desc.replace("khô", "ẩm ướt")
            elif humid_c < 30:
                desc = desc.replace("ẩm", "khô")
                
            if wind_c > 8:
                desc += " & Gió mạnh"

            # (tuỳ chọn) thêm mô tả theo gió
            # if wind_c > 8: desc += " & Gió mạnh"

            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO weather_cluster (cluster_id, cluster_desc) VALUES (%s, %s)",
                    (cid, desc),
                )
                conn.commit()

            print(
                f"   -> Cluster saved: id={cid}, desc='{desc}', "
                f"center_temp={temp_c:.1f}°C, center_humid={humid_c:.1f}%, center_wind={wind_c:.1f}m/s"
            )

    except Exception as e:
        print(f">>> [Clustering] Error: {e}")


def main():
    print(f">>> [Clustering] Sleeping {STARTUP_DELAY_SEC}s for DB to be ready...")
    time.sleep(STARTUP_DELAY_SEC)

    # Chạy 1 lần khi start
    task()

    # Lên lịch chạy hàng ngày
    print(f">>> [Clustering] Scheduling task every {RUN_INTERVAL_DAYS} day(s).")
    schedule.every(RUN_INTERVAL_DAYS).days.do(task)

    while True:
        try:
            schedule.run_pending()
        except Exception as e:
            print(f">>> [Clustering] Scheduler error: {e}")
        time.sleep(1)


if __name__ == "__main__":
    main()