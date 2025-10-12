
# ETL Postgres → CSV → Cleaning → Elasticsearch

## Deskripsi
Proyek ini membangun pipeline **ETL terjadwal** untuk memproses dataset penjualan video game. Pipeline ini mengotomatisasi proses **Extract** data dari **PostgreSQL**, **Clean** data untuk persiapan, dan akhirnya **Load** data ke **Elasticsearch**. Data yang telah diindeks kemudian digunakan untuk visualisasi dengan **Kibana** untuk menganalisis tren penjualan video game berdasarkan **genre**, **platform**, **wilayah**, dan **tahun**.

---

## Tujuan
- Mengidentifikasi **genre dan platform** yang paling laris secara global.
- Membandingkan preferensi **NA**, **EU**, **JP**, dan **Global** dalam penjualan video game.
- Melihat **pergeseran tren tahunan** untuk keputusan *timing* rilis, **remaster/remake**, serta kanal distribusi (fisik vs digital).

---

## Dataset
Sumber data berasal dari **Kaggle**:
- [Dataset Penjualan Video Game](https://www.kaggle.com/datasets/zahidmughal2343/video-games-sale)
- Kolom utama:  
  `Name`, `Platform`, `Year`, `Genre`, `Publisher`, `NA_Sales`, `EU_Sales`, `JP_Sales`, `Other_Sales`, `Global_Sales`

### Struktur Tabel:
```sql
CREATE TABLE table_m3 (
    Rank INT PRIMARY KEY,
    Name VARCHAR(255),
    Platform VARCHAR(100),
    Year FLOAT(50),
    Genre VARCHAR(100),
    Publisher VARCHAR(100),
    NA_Sales FLOAT(50),
    EU_Sales FLOAT(50),
    JP_Sales FLOAT(50),
    Other_Sales FLOAT(50),
    Global_Sales FLOAT(50)
);
```

---

## Tools & Teknologi
- **Airflow**: Untuk orkestrasi workflow ETL.
- **PostgreSQL**: Sebagai database sumber data.
- **Elasticsearch**: Untuk penyimpanan dan query data terindeks.
- **Kibana**: Untuk visualisasi dan analisis data.
- **Python**: Untuk semua pemrosesan data dan integrasi sistem.

---

## Alur ETL
1. **Extract**: Mengambil data dari PostgreSQL dan menyimpannya dalam file CSV (`P2M3_Ali_Abdurrahman_raw.csv`).
2. **Preprocess**: Data dibersihkan, termasuk standarisasi nama kolom, penghapusan nilai kosong pada kolom penting, dan penghapusan duplikat. Hasilnya disimpan dalam file CSV yang bersih (`P2M3_Ali_Abdurrahman_clean.csv`).
3. **Load**: Data yang telah dibersihkan diindeks ke Elasticsearch untuk analisis lebih lanjut.

---

## Jadwal ETL
Pipeline dijalankan menggunakan **Airflow** dengan jadwal cron:  
`10,20,30 9 * 11 6` — Menjalankan tugas setiap Sabtu pada bulan November pukul 09:10, 09:20, dan 09:30 WIB.

---

## Dependencies
- pandas
- numpy
- sqlalchemy
- elasticsearch
- airflow
- pendulum

---

## Lisensi
Proyek ini dilisensikan di bawah **MIT License**.

---

## Kontributor
- [Ali / @aliabdurrahman10](https://github.com/aliabdurrahman10)
