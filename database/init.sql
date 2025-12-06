-- 1. Bảng Dữ Liệu Thô (Ingestion)
CREATE TABLE IF NOT EXISTS weather_raw (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMPTZ UNIQUE DEFAULT CURRENT_TIMESTAMP,
    temp REAL, humidity INTEGER, pressure INTEGER, weather_main VARCHAR(50), wind_speed REAL
);

-- 2. Bảng Dự Báo (Prediction)
CREATE TABLE IF NOT EXISTS weather_prediction (
    id SERIAL PRIMARY KEY,
    created_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    target_time TIMESTAMPTZ, -- Thời điểm dự báo cho tương lai
    predicted_temp REAL,
    trend_note VARCHAR(50) -- Ghi chú xu hướng (Tăng/Giảm)
);

-- 3. Bảng Thống Kê & Trạng Thái (Analysis)
CREATE TABLE IF NOT EXISTS weather_stats (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    avg_temp_24h REAL,
    max_temp_24h REAL,
    min_temp_24h REAL,
    status_label VARCHAR(100) -- Ví dụ: "Nắng nóng", "Bình thường"
);

-- 4. Bảng Phân Cụm (Clustering)
CREATE TABLE IF NOT EXISTS weather_cluster (
    id SERIAL PRIMARY KEY,
    timestamp TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    cluster_id INTEGER, -- Nhóm 0, 1, 2
    cluster_desc VARCHAR(100) -- Mô tả: "Nóng ẩm", "Mát mẻ"...
);