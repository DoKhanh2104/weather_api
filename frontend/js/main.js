const API_BASE = "http://localhost:8000";
let RAW_DATA = [];
let CLUSTER_INFO = null;
let ANALYSIS_HISTORY = null;
let FILTERED_DATA = null;

// --- 1. CORE API FUNCTIONS ---
async function initApp(pageCallback) {
    showLoading(true);
    try {
        console.log("🚀 Loading data...");

        // Gọi song song 5 API
        const [resData, resPred, resAnal, resClust, resAnalHist] = await Promise.all([
            fetch(`${API_BASE}/data`),
            fetch(`${API_BASE}/prediction`),
            fetch(`${API_BASE}/analysis`),
            fetch(`${API_BASE}/clustering`),
            fetch(`${API_BASE}/analysis/history?limit=200`)
        ]);

        const jsonData = await resData.json();
        const jsonPred = await resPred.json();
        const jsonAnal = await resAnal.json();
        const jsonClust = await resClust.json();
        const jsonAnalHist = await resAnalHist.json();

        // Sắp xếp time tăng dần để vẽ biểu đồ không bị rối
        RAW_DATA = (jsonData.raw || []).sort(
            (a, b) => new Date(a.timestamp) - new Date(b.timestamp)
        );
        CLUSTER_INFO = jsonClust;
        ANALYSIS_HISTORY = jsonAnalHist;

        if (pageCallback) pageCallback(jsonData, jsonPred, jsonAnal);
    } catch (err) {
        console.error(err);
    } finally {
        showLoading(false);
    }
}

async function triggerRefresh() {
    const btn = document.querySelector('.btn-success');
    if (btn) {
        btn.disabled = true;
        btn.innerHTML = '⏳ Đang làm mới...';
    }

    try {
        const res = await fetch(`${API_BASE}/refresh`, { method: 'POST' });
        const json = await res.json();
        if (json.status === 'success') {
            console.log("Refreshed: " + json.message);
            const currentCallback = window.renderPage || null;
            await initApp(currentCallback);
        } else {
            alert("❌ Lỗi: " + json.message);
        }
    } catch (e) {
        alert("Lỗi: " + e);
    } finally {
        if (btn) {
            btn.disabled = false;
            btn.innerHTML = '🔄 Làm mới';
        }
    }
}

async function triggerCrawl() {
    const btn = document.querySelector('.btn-warning');
    if (btn) {
        btn.disabled = true;
        btn.innerHTML = '⏳ Đang cào...';
    }

    try {
        const res = await fetch(`${API_BASE}/backfill`, { method: 'POST' });
        const json = await res.json();
        if (json.status === 'success') {
            console.log("Backfilled: " + json.message);
            alert(`✅ Thành công! Đã cào ${json.total_rows} dòng dữ liệu`);
            const currentCallback = window.renderPage || null;
            await initApp(currentCallback);
        } else {
            alert("❌ Lỗi: " + json.message);
        }
    } catch (e) {
        alert("Lỗi: " + e);
    } finally {
        if (btn) {
            btn.disabled = false;
            btn.innerHTML = '⚡ Cào ngay';
        }
    }
}


function showLoading(show) {
    const el = document.getElementById('loading');
    if (el) el.style.display = show ? 'flex' : 'none';
}

// --- Helper: lấy data đang áp dụng filter (nếu có) ---
function getDataForCharts() {
    if (FILTERED_DATA && FILTERED_DATA.length) return FILTERED_DATA;
    return RAW_DATA;
}

// --- 2. RESAMPLE / STAT HELPERS ---
function resampleData(data, interval, metric) {
    const groups = {};
    data.forEach(d => {
        const date = new Date(d.timestamp);
        let key;

        if (interval === 'day') {
            key = date.toISOString().split('T')[0];
        } else if (interval === 'week') {
            const tmp = new Date(date); // tránh mutate date gốc
            const day = tmp.getDay(); // 0 = CN, 1 = T2
            const diff = tmp.getDate() - day + (day === 0 ? -6 : 1); // về thứ 2
            tmp.setDate(diff);
            key = tmp.toISOString().split('T')[0];
        } else if (interval === 'month') {
            key = date.toISOString().slice(0, 7); // YYYY-MM
        }

        if (!groups[key]) groups[key] = [];
        groups[key].push(d[metric]);
    });

    const sortedKeys = Object.keys(groups).sort();
    const x = [];
    const y = [];

    sortedKeys.forEach(k => {
        const v = groups[k];
        x.push(k);
        y.push(v.reduce((a, b) => a + b, 0) / v.length);
    });

    return { x, y };
}

function calculateMovingAvg(data, window) {
    const result = [];
    for (let i = 0; i < data.length; i++) {
        if (i < window - 1) { result.push(null); continue; }
        let sum = 0;
        for (let j = 0; j < window; j++) sum += data[i - j];
        result.push(sum / window);
    }
    return result;
}

function calculateCorrelation(x, y) {
    const n = x.length;
    if (n === 0) return 0;
    const sumX = x.reduce((a, b) => a + b, 0);
    const sumY = y.reduce((a, b) => a + b, 0);
    const sumXY = x.reduce((s, xi, i) => s + xi * y[i], 0);
    const sumX2 = x.reduce((s, xi) => s + xi * xi, 0);
    const sumY2 = y.reduce((s, yi) => s + yi * yi, 0);
    const num = (n * sumXY) - (sumX * sumY);
    const den = Math.sqrt((n * sumX2 - sumX * sumX) * (n * sumY2 - sumY * sumY));
    return (den === 0) ? 0 : num / den;
}

// --- 3. FILTER THEO NGÀY (cho analytics) ---
function applyTimeFilter() {
    const from = document.getElementById('filter-from')?.value;
    const to = document.getElementById('filter-to')?.value;
    if (!from && !to) return;

    FILTERED_DATA = RAW_DATA.filter(d => {
        const t = new Date(d.timestamp);
        if (from && t < new Date(from)) return false;
        if (to && t > new Date(to + 'T23:59:59')) return false;
        return true;
    });

    console.log("Filter applied, rows:", FILTERED_DATA.length);
}

function resetTimeFilter() {
    FILTERED_DATA = null;
    if (document.getElementById('filter-from')) document.getElementById('filter-from').value = "";
    if (document.getElementById('filter-to')) document.getElementById('filter-to').value = "";
}