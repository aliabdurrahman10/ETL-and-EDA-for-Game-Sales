# ETL Postgres → CSV → Cleaning → Elasticsearch + Dashboard Kibana  
**Studi Kasus:** Analisis Penjualan Video Game (NA/EU/JP/Global)

> Proyek ini membangun pipeline **ETL terjadwal** dari **PostgreSQL → CSV → pembersihan → Elasticsearch**, lalu menyajikan **dashboard Kibana** (tanpa ketergantungan bar/pie sebagai visual utama) untuk mengungkap tren **genre × tahun**, **preferensi wilayah (NA/EU/JP)**, **platform/publisher**, dan **game terlaris**.

---

## Problem Background
Developer/publisher kerap kesulitan menyusun **strategi rilis & portofolio** karena preferensi pemain berubah lintas **genre**, **platform**, dan **wilayah** serta bergeser antar-tahun. Tujuan proyek ini:
- Mengidentifikasi **genre & platform** paling laku secara global.
- Membandingkan preferensi **NA, EU, JP** dengan metrik yang sebanding.
- Melihat **pergeseran tren tahunan** untuk keputusan *timing* rilis, **remaster/remake**, serta kanal distribusi (fisik vs digital).

---

## Project Output
- **Pipeline ETL terjadwal** (Airflow) yang mengekstrak data dari **PostgreSQL**, membersihkan, lalu **mengindeks ke Elasticsearch** (`index: games`).
- **Dashboard Kibana** berisi (visual utama non-bar/pie):
  - **Heatmap**: *Global Sales* **Genre × Tahun** (warna = intensitas penjualan).
  - **100% Stacked Area**: **Share of Sales by Genre per Year** (proporsi/market share tahunan).
  - **Tren Wilayah** (NA/EU/JP/Global) per tahun (line/area).
  - **Gauge/Metric/Tag Cloud**: KPI ringkas (Total global, kontribusi wilayah, top genre/platform).
- **Dokumen Insight** dalam format **markdown siap tempel** untuk tiap visual.

---

## Data
- **Sumber:** https://www.kaggle.com/datasets/zahidmughal2343/video-games-sale
- **Kolom utama:**  
  `Name`, `Platform`, `Year` (float), `Genre`, `Publisher`,  
  `NA_Sales`, `EU_Sales`, `JP_Sales`, `Other_Sales`, `Global_Sales`  → **satuan: juta unit (million)**.
- **Kualitas & praproses (di task `preprocess_data()`):**
  - Penamaan kolom → **lowercase**.
  - **Drop NA** di kolom penting (`year`, `publisher`).
  - **Drop duplicates**.
- **Beberapa catatan saat visualisasi di Kibana:**
  - Gunakan field `.keyword` untuk kategori (mis. `genre.keyword`, `platform.keyword`).
  - Perlakukan `year` sebagai **numeric** (Histogram interval = 1).  
  - Tambahkan filter global disarankan:  
    `year >= 1980 and year <= 2016 and global_sales != 0`.

---

## Method
**1) ETL DAG (Airflow)**  
- **Jadwal (cron):** `10,20,30 9 * 11 6` → Sabtu di bulan November, pukul **09:10/09:20/09:30 WIB**.  
- **Alur tugas:**
  1. **extract()** — tarik dari PostgreSQL (`table_m3`) → simpan **CSV raw**: `/opt/airflow/dags/P2M3_Ali_Abdurrahman_raw.csv`.
  2. **preprocess_data()** — bersihkan (lowercase, drop NA, drop duplikat) → simpan **CSV bersih**: `/opt/airflow/dags/P2M3_Ali_Abdurrahman_clean.csv`.
  3. **load()** — indeks **row-by-row** ke **Elasticsearch** (`index: games`).
- **Dependensi:** `start → extract → preprocess_data → load → end`.

**2) Visualisasi (Kibana)**  
- **Heatmap Genre × Tahun**  
  - *Metric*: `Sum(global_sales)`  
  - *X-axis*: `Histogram(year)` interval `1`, `Show empty buckets ON`, `Extend bounds` (Min/Max sesuai data)  
  - *Y-axis*: `Terms(genre.keyword)` → `Order by: Sum(global_sales) desc`, `Size: Top-8`, **Group others ON**  
  - *Options*: palet kontras (Viridis/YlOrRd), `Number of colors: 6–7`
- **100% Stacked Area (Share by Genre)**  
  - *Metric*: `Sum(global_sales)`  
  - *X-axis*: `Histogram(year)`  
  - *Split series*: `Terms(genre.keyword)` (Top-8)  
  - *Y-axes*: **Mode = Percentage**, extents 0–100.
- **Tren Wilayah**  
  - Panel per wilayah atau *split series*: `Sum(na_sales)`, `Sum(eu_sales)`, `Sum(jp_sales)`, `Sum(global_sales)`  
  - *X-axis*: tahun (Histogram).
- **Gauge/Metric/Tag Cloud**  
  - KPI: total penjualan global, Top genre/platform/publisher.

---

## Stacks
- **Workflow & Orkestrasi:** Apache **Airflow**
- **DB Sumber:** **PostgreSQL**
- **Penyimpanan & Query:** **Elasticsearch**
- **Visualisasi:** **Kibana**
- **Bahasa/Lib:** Python 3.x, `pandas`, `sqlalchemy`, `pendulum`, `elasticsearch-py`
- **(Opsional EDA):** `matplotlib`

---

## Insight Singkat (dari dashboard)
- **Puncak 2005–2012** di banyak genre; **Action** & **Sports** paling dominan.  
- **NA/EU** adalah pasar ritel terbesar; **JP** lebih kecil & cenderung **mobile/RPG**.  
- **Bundling** (contoh *Wii Sports*) efektif; **live-ops** (contoh *GTA V/Online*) memperpanjang *long tail*.  
- **IP 2000-an** layak dijadikan **remaster/remake/port** untuk monetisasi cepat.

---

## Reference
`Link pendukung (teknis & konteks bisnis)`

**Teknis:**
- Airflow DAGs — <https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dags.html>  
- SQLAlchemy — <https://docs.sqlalchemy.org/>  
- Elasticsearch Python — <https://elasticsearch-py.readthedocs.io/>  
- Kibana (Visualize) — <https://www.elastic.co/guide/en/kibana/current/visualize.html>

**Konteks bisnis & pasar (contoh rujukan):**
- Puncak ritel 2008 (AS, NPD) — <https://www.gamespot.com/articles/npd-2008-game-sales-reach-21-billion-wii-play-sells-528m/1100-6203257/>  
- Bundling *Wii Sports* — <https://www.wired.com/2006/09/wii-to-arrive-bearing-gifts>  
- GTA V & Live-ops (Take-Two IR) — <https://ir.take2games.com/static-files/9a22a038-45bc-48df-8391-07705b355877>  
- Pergeseran ke digital (UK/ERA/GfK) — <https://gameworldobserver.com/2024/03/07/uk-games-market-2023-report-best-selling-games-consoles>  
- Pasar mobile Jepang — <https://sensortower.com/blog/2024-japan-mobile-gaming-market-insights>