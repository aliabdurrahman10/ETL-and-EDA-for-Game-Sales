"""
========================================================
Milestone 3

Nama    : Ali Abdurrahman
Batch   : FTDS-030 / HCK-M3
Judul   : ETL Postgres → CSV → Cleaning → Elasticsearch
Jadwal  : Sabtu di bulan November (09:10, 09:20, 09:30) WIB

Deskripsi singkat:
Program ini mengotomatisasi pipeline ETL untuk dataset penjualan video game.
Alur utama:
1) extract         : ambil data dari PostgreSQL → simpan CSV (artefak antar-task)
2) preprocess_data : bersihkan data (lowercase kolom, drop NA, drop duplikat)
3) load            : indeks data bersih ke Elasticsearch (index: games)

Catatan:
- Timezone disetel ke Asia/Jakarta (WIB).
- Jadwal pakai cron: 10,20,30 9 * 11 6  → menit 10/20/30, jam 09, bulan 11, hari Sabtu.
========================================================
"""

# =========================
# ETL DAG: Postgres → CSV → Clean → Elasticsearch
# Jadwal: Sabtu (6) di bulan November (11) pukul 09:10, 09:20, 09:30 WIB
# =========================

import pandas as pd
import pendulum
from sqlalchemy import create_engine
from airflow import DAG
from airflow.decorators import task
from airflow.operators.empty import EmptyOperator
from elasticsearch import Elasticsearch

# -------------------------
# Timezone & default_args
# -------------------------
local_tz = pendulum.timezone("Asia/Jakarta")  # pastikan semua jadwal ke WIB
default_args = {
    "owner": "Ali",
    "start_date": pendulum.datetime(2024, 11, 1, tz=local_tz),
}

# -------------------------
# Definisi DAG
# -------------------------
with DAG(
    dag_id="etl_csv_files",               # nama unik DAG
    description="etl files",              # deskripsi tampil di UI
    # cron: menit 10,20,30 | jam 9 | hari-bulan * | bulan 11 | hari-pekan 6 (Sabtu)
    schedule_interval="10,20,30 9 * 11 6",
    default_args=default_args,            # argumen default untuk seluruh task
    catchup=False,                        # jangan jalankan backlog sejak start_date
) as dag:
    # task dummy untuk penanda awal/akhir
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    # -------------------------
    # Task: EXTRACT
    # -------------------------
    @task()
    def extract():
        """
        Fungsi ini mengambil data dari PostgreSQL lalu menyimpannya sebagai CSV
        untuk menjadi artefak antar-task (input bagi proses cleaning).

        Parameters
        ----------
        (tidak ada) : kredensial & koneksi didefinisikan di dalam fungsi.

        Proses
        ------
        - Menyusun SQLAlchemy connection URL (driver psycopg2).
        - Membuka koneksi dan menjalankan SELECT * FROM table_m3.
        - Menyimpan hasil ke /opt/airflow/dags/P2M3_Ali_Abdurrahman_raw.csv.

        Returns
        -------
        None
            Artefak keluarannya berupa file CSV di path di atas.

        Contoh penggunaan
        -----------------
        Dipanggil otomatis oleh Airflow sebagai task:
            extract()
        """
        # kredensial/parameter koneksi (bisa pindah ke Airflow Variable/Connection)
        database = "airflow"
        username = "airflow"
        password = "airflow"
        host = "postgres"

        # SQLAlchemy URL (driver psycopg2)
        postgres_url = f"postgresql+psycopg2://{username}:{password}@{host}/{database}"

        # buat engine & buka koneksi
        engine = create_engine(postgres_url)
        conn = engine.connect()

        try:
            # tarik data dari tabel sumber ke DataFrame
            df = pd.read_sql("select * from table_m3", conn)  # TODO: sesuaikan nama tabel/kueri

            # simpan hasil extract sebagai CSV (artefak antar-task)
            df.to_csv("/opt/airflow/dags/P2M3_Ali_Abdurrahman_raw.csv", index=False)
            print("Extract success → /opt/airflow/dags/P2M3_Ali_Abdurrahman_raw.csv")
        finally:
            # tutup koneksi supaya tidak bocor
            conn.close()

    # -------------------------
    # Task: PREPROCESS / CLEAN
    # -------------------------
    @task()
    def preprocess_data():
        """
        Fungsi ini membersihkan data hasil extract agar siap di-load ke Elasticsearch.

        Parameters
        ----------
        (tidak ada)
            Sumber data dibaca dari CSV hasil task extract:
            /opt/airflow/dags/P2M3_Ali_Abdurrahman_raw.csv

        Proses
        ------
        - Standarkan nama kolom menjadi lowercase.
        - Drop baris dengan nilai kosong pada kolom penting ('year', 'publisher').
        - Drop baris duplikat jika ada.
        - Simpan hasil bersih ke:
          /opt/airflow/dags/P2M3_Ali_Abdurrahman_clean.csv

        Returns
        -------
        None
            Artefak keluarannya adalah file CSV hasil cleaning.

        Contoh penggunaan
        -----------------
            preprocess_data()
        """
        # baca hasil extract
        df = pd.read_csv("/opt/airflow/dags/P2M3_Ali_Abdurrahman_raw.csv")

        # standarkan nama kolom dulu untuk hindari masalah case-sensitivity
        df.columns = df.columns.str.lower()

        # aturan kebersihan data: buang baris yang kosong di kolom penting
        df.dropna(subset=["year", "publisher"], inplace=True)

        # hilangkan baris duplikat (kalau ada)
        df.drop_duplicates(inplace=True)

        # simpan data hasil bersih untuk langkah load
        df.to_csv("/opt/airflow/dags/P2M3_Ali_Abdurrahman_clean.csv", index=False)
        print("Preprocess success → /opt/airflow/dags/P2M3_Ali_Abdurrahman_clean.csv")
        print(df.head())  # preview 5 baris pertama di log

    # -------------------------
    # Task: LOAD ke Elasticsearch
    # -------------------------
    @task()
    def load():
        """
        Fungsi ini melakukan proses load/indexing data bersih ke Elasticsearch.

        Parameters
        ----------
        (tidak ada)
            Sumber data:
            /opt/airflow/dags/P2M3_Ali_Abdurrahman_clean.csv

        Proses
        ------
        - Inisialisasi klien Elasticsearch (demo: tanpa autentikasi).
        - Membaca CSV hasil cleaning.
        - Mengindeks setiap baris sebagai dokumen ke index 'games'.

        Returns
        -------
        None
            Output berupa dokumen-dokumen yang tersimpan di Elasticsearch.

        Contoh penggunaan
        -----------------
            load()
        """
        # inisialisasi klien Elasticsearch (demo: tanpa auth)
        es = Elasticsearch("http://elasticsearch:9200")
        print(f"Elasticsearch reachable: {es.ping()}")

        # baca dataset yang sudah dibersihkan
        df = pd.read_csv("/opt/airflow/dags/P2M3_Ali_Abdurrahman_clean.csv")

        # index setiap baris sebagai dokumen di indeks 'games'
        for i, row in df.iterrows():
            # ES 7.x: gunakan body=... (dict)
            es.index(index="games", id=i + 1, body=row.to_dict())

        print(f"Indexed {len(df)} documents into 'games'")

    # -------------------------
    # Dependency / Urutan eksekusi
    # -------------------------
    # start → extract → preprocess → load → end (graf berarah tanpa siklus = DAG)
    start >> extract() >> preprocess_data() >> load() >> end
