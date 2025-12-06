from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
import psycopg2
import psycopg2.extras
import os
import requests
import pandas as pd
import numpy as np
import io
from sklearn.linear_model import LinearRegression
from sklearn.cluster import KMeans
from datetime import datetime, timedelta

app = FastAPI(title="Weather Microservices API", version="4.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

def get_conn():
    return psycopg2.connect(
        host=os.getenv("DB_HOST"), database=os.getenv("DB_DATABASE"),
        user=os.getenv("DB_USER"), password=os.getenv("DB_PASSWORD")
    )

# ============================================================
# 1. GET DATA (TỔNG HỢP TỪ 4 BẢNG)
# ============================================================
@app.get("/data", tags=["Core"])
def get_data():
    conn = get_conn()
    cur = conn.cursor()
    
    # 1. Lấy RAW (Bảng weather_raw)
    cur.execute("SELECT timestamp, temp, humidity, pressure, wind_speed FROM weather_raw ORDER BY timestamp DESC LIMIT 10000")
    raw = cur.fetchall()
    
    # 2. Lấy PREDICTION mới nhất (Bảng weather_prediction)
    cur.execute("SELECT predicted_temp FROM weather_prediction ORDER BY created_at DESC LIMIT 1")
    pred = cur.fetchone()
    
    # 3. Lấy STATS/ANALYSIS mới nhất (Bảng weather_stats)
    cur.execute("SELECT status_label, avg_temp_24h FROM weather_stats ORDER BY timestamp DESC LIMIT 1")
    stat = cur.fetchone()
    
    # 4. Lấy CLUSTER mới nhất (Bảng weather_cluster)
    cur.execute("SELECT cluster_id, cluster_desc FROM weather_cluster ORDER BY timestamp DESC LIMIT 1")
    clust = cur.fetchone()
    
    conn.close()
    
    return {
        "raw": [{"timestamp": r[0], "temp": r[1], "humid": r[2], "press": r[3], "wind": r[4]} for r in raw],
        "prediction": pred[0] if pred else 0,
        "analysis": {
            "status": stat[0] if stat else "N/A",
            "avg_temp": stat[1] if stat else 0,
            "cluster": clust[0] if clust else 0,
            "cluster_desc": clust[1] if clust else ""
        }
    }

# ============================================================
# 2. CÁC API CHI TIẾT (GET)
# ============================================================
@app.get("/prediction", tags=["AI"])
def get_prediction():
    """Lấy chi tiết từ bảng weather_prediction"""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT predicted_temp, target_time, trend_note FROM weather_prediction ORDER BY created_at DESC LIMIT 1")
    pred = cur.fetchone()
    cur.execute("SELECT temp FROM weather_raw ORDER BY timestamp DESC LIMIT 1")
    curr = cur.fetchone()
    conn.close()
    
    if not pred: return {"status": "No Data"}
    current_temp = curr[0] if curr else 0
    
    return {
        "current": current_temp,
        "forecast_temp_24h": pred[0],
        "target_time": pred[1],
        "trend_note": pred[2]
    }

@app.get("/analysis", tags=["AI"])
def get_analysis():
    """Lấy chi tiết từ bảng weather_stats"""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT avg_temp_24h, max_temp_24h, min_temp_24h, status_label, timestamp FROM weather_stats ORDER BY timestamp DESC LIMIT 1")
    stat = cur.fetchone()
    conn.close()
    
    if not stat: return {"status": "No Data"}
    
    return {
        "avg": stat[0], "max": stat[1], "min": stat[2],
        "status": stat[3], "updated_at": stat[4]
    }

@app.get("/clustering", tags=["AI"])
def get_clustering():
    """Lấy chi tiết từ bảng weather_cluster (và demo tâm cụm)"""
    conn = get_conn()
    cur = conn.cursor()
    cur.execute("SELECT cluster_id, cluster_desc FROM weather_cluster ORDER BY timestamp DESC LIMIT 1")
    clust = cur.fetchone()
    
    # Chạy lại K-Means nhẹ để lấy tâm cụm hiển thị chơi (Optional)
    df = pd.read_sql("SELECT temp, humidity, wind_speed FROM weather_raw ORDER BY timestamp DESC LIMIT 2000", conn)
    centers = []
    if len(df) > 50:
        kmeans = KMeans(n_clusters=3, n_init=10).fit(df)
        for i in range(3):
            c = kmeans.cluster_centers_[i]
            centers.append({"id": i, "temp": round(c[0],1), "humid": round(c[1],1)})

    conn.close()
    return {
        "current_cluster": clust[0] if clust else 0,
        "description": clust[1] if clust else "N/A",
        "cluster_centers": centers
    }

@app.get("/analysis/history", tags=["AI"])
def get_analysis_history(limit: int = 200):
    """
    Lấy lịch sử thống kê từ bảng weather_stats để vẽ chart.
    Mặc định trả về 'limit' bản ghi gần nhất (200).
    """
    try:
        conn = get_conn()
        # Lấy limit bản ghi gần nhất
        query = """
            SELECT timestamp, avg_temp_24h, max_temp_24h, min_temp_24h, status_label
            FROM weather_stats
            ORDER BY timestamp DESC
            LIMIT %s
        """
        # Dùng pandas cho tiện xử lý
        df = pd.read_sql(query, conn, params=(limit,))
        conn.close()

        if df.empty:
            return {"status": "No Data", "data": []}

        # Sắp xếp lại theo thời gian tăng dần cho dễ vẽ biểu đồ
        df = df.sort_values("timestamp")

        data = []
        for _, row in df.iterrows():
            data.append({
                "timestamp": row["timestamp"],
                "avg": float(row["avg_temp_24h"]),
                "max": float(row["max_temp_24h"]),
                "min": float(row["min_temp_24h"]),
                "status": row["status_label"],
            })

        return {"status": "ok", "data": data}

    except Exception as e:
        return {"status": "error", "message": str(e)}


def run_prediction(conn):
    """Đọc từ weather_raw, tính dự báo, ghi 1 dòng vào weather_prediction. Trả về (pred_val, trend_note)."""
    query = """
        SELECT timestamp, temp, humidity, pressure, wind_speed, weather_main 
        FROM weather_raw 
        ORDER BY timestamp ASC
    """
    df = pd.read_sql(query, conn)

    if len(df) < 50:
        return None, "Not enough data"

    df["timestamp"] = pd.to_datetime(df["timestamp"])
    df["hour"] = df["timestamp"].dt.hour
    df["month"] = df["timestamp"].dt.month

    # One-hot đơn giản
    df = pd.get_dummies(df, columns=["weather_main"], drop_first=False)

    drop_cols = ["timestamp", "temp"]
    feature_cols = [c for c in df.columns if c not in drop_cols]

    X = df[feature_cols].astype(float)
    y = df["temp"].astype(float)

    model = LinearRegression()
    model.fit(X, y)

    now = datetime.now()
    target_time = now + timedelta(days=1)

    last_row = df.iloc[[-1]].copy()
    current_temp = float(last_row["temp"].values[0])

    last_row["hour"] = target_time.hour
    last_row["month"] = target_time.month

    for col in feature_cols:
        if col not in last_row.columns:
            last_row[col] = 0.0

    X_future = last_row[feature_cols].astype(float)
    pred_val = float(model.predict(X_future)[0])

    trend_note = "Ổn định"
    if pred_val > current_temp + 0.5:
        trend_note = "Tăng"
    elif pred_val < current_temp - 0.5:
        trend_note = "Giảm"

    cur = conn.cursor()
    cur.execute(
        "INSERT INTO weather_prediction (predicted_temp, target_time, trend_note) VALUES (%s, %s, %s)",
        (pred_val, target_time, trend_note),
    )
    conn.commit()

    return pred_val, trend_note


def run_analysis(conn):
    """Đọc 24h qua từ weather_raw, tính thống kê, ghi 1 dòng vào weather_stats. Trả về (avg_t, max_t, min_t, status)."""
    now = datetime.utcnow()
    past_24h = now - timedelta(hours=24)

    query = """
        SELECT timestamp, temp
        FROM weather_raw
        WHERE timestamp >= %s
        ORDER BY timestamp DESC
    """
    df = pd.read_sql(query, conn, params=(past_24h,))

    if df.empty:
        return None, None, None, "No data"

    avg_t = float(df["temp"].mean())
    max_t = float(df["temp"].max())
    min_t = float(df["temp"].min())
    curr = float(df.iloc[0]["temp"])

    status = "Bình thường"
    if curr > 35:
        status = "Nắng nóng"
    elif curr < 15:
        status = "Rét đậm"
    elif curr > avg_t + 2:
        status = "Nóng hơn TB"
    elif curr < avg_t - 2:
        status = "Lạnh hơn TB"

    cur = conn.cursor()
    cur.execute(
        "INSERT INTO weather_stats (avg_temp_24h, max_temp_24h, min_temp_24h, status_label) VALUES (%s, %s, %s, %s)",
        (avg_t, max_t, min_t, status),
    )
    conn.commit()

    return avg_t, max_t, min_t, status


def run_clustering(conn):
    """Đọc ~2000 dòng mới nhất từ weather_raw, cluster, ghi 1 dòng vào weather_cluster. Trả về (cid, desc)."""
    df = pd.read_sql(
        "SELECT temp, humidity, wind_speed FROM weather_raw ORDER BY timestamp DESC LIMIT 2000",
        conn,
    )

    if len(df) <= 50:
        return None, "Not enough data"

    X = df[["temp", "humidity", "wind_speed"]]
    kmeans = KMeans(n_clusters=3, n_init=10, random_state=42).fit(X)

    latest_point = X.iloc[[0]]
    cid = int(kmeans.predict(latest_point)[0])
    center = kmeans.cluster_centers_[cid]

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

    cur = conn.cursor()
    cur.execute(
        "INSERT INTO weather_cluster (cluster_id, cluster_desc) VALUES (%s, %s)",
        (cid, desc),
    )
    conn.commit()

    return cid, desc
# ============================================================
# 3. REFRESH (CÀO + TÍNH TOÁN 3 BẢNG)
# ============================================================
@app.post("/refresh", tags=["Action"])
def refresh():
    try:
        # 1. CÀO DỮ LIỆU (thêm 1 dòng vào weather_raw)
        API = os.getenv("OWM_API_KEY")
        LAT = os.getenv("LAT")
        LON = os.getenv("LON")

        if not API or not LAT or not LON:
            return {"status": "error", "message": "Missing OWM_API_KEY / LAT / LON"}

        res = requests.get(
            f"https://api.openweathermap.org/data/2.5/weather?lat={LAT}&lon={LON}&appid={API}&units=metric",
            timeout=5,
        )
        if res.status_code != 200:
            return {"status": "error", "message": f"API error: {res.status_code} {res.text}"}

        data = res.json()
        val = (
            data["main"]["temp"],
            data["main"]["humidity"],
            data["main"]["pressure"],
            data["weather"][0]["main"] if data.get("weather") else "Unknown",
            data["wind"]["speed"],
        )

        conn = get_conn()
        cur = conn.cursor()
        cur.execute(
            "INSERT INTO weather_raw (temp, humidity, pressure, weather_main, wind_speed) "
            "VALUES (%s,%s,%s,%s,%s)",
            val,
        )
        conn.commit()

        # 2. GỌI CÁC BƯỚC ML/ANALYSIS/CLUSTER NGAY LẬP TỨC
        pred_val, trend_note = run_prediction(conn)
        avg_t, max_t, min_t, status = run_analysis(conn)
        cid, desc = run_clustering(conn)

        conn.close()

        return {
            "status": "success",
            "message": f"Updated: {val[0]}°C",
            "debug": {
                "prediction": pred_val,
                "trend_note": trend_note,
                "avg_temp_24h": avg_t,
                "status_label": status,
                "cluster_id": cid,
                "cluster_desc": desc,
            },
        }

    except Exception as e:
        return {"status": "error", "message": str(e)}

@app.post("/backfill", tags=["Action"])
def backfill():
    """Gọi trực tiếp ingestion service để chạy auto_backfill"""
    try:
        # Gọi HTTP request đến ingestion service
        res = requests.post("http://ingestion:8001/trigger-backfill", timeout=120)
        
        if res.status_code == 200:
            return res.json()
        else:
            return {"status": "error", "message": f"Ingestion service error: {res.status_code}"}
        
    except Exception as e:
        return {"status": "error", "message": str(e)}

@app.get("/export", tags=["3. Action"])
def export():
    try:
        conn = get_conn()
        df = pd.read_sql("SELECT * FROM weather_raw", conn)
        conn.close()
        stream = io.StringIO(); df.to_csv(stream, index=False)
        return StreamingResponse(iter([stream.getvalue()]), media_type="text/csv", headers={"Content-Disposition": "attachment; filename=data.csv"})
    except Exception as e: return {"error": str(e)}