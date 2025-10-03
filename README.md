# Weather Data Pipeline with Apache Airflow

Pipeline ETL sederhana untuk mengambil data cuaca dari Open-Meteo API dan menyimpannya ke Supabase Storage.

## Apa yang Dilakukan Pipeline Ini?

1. **Extract** - Ambil data cuaca dari Open-Meteo API
2. **Transform** - Ubah data JSON jadi format Parquet per hari
3. **Load** - Upload ke Supabase Storage
4. **Notify** - Kirim notifikasi ke Telegram

**Schedule**: Otomatis jalan setiap 6 jam

---

## Struktur Folder

```
.
├── config/
│   ├── airflow.cfg
│   └── sample_variables.json      # Template untuk Airflow Variables
├── dags/
│   └── dag_pipeline.py            # Pipeline utama
├── helpers/
│   └── telegram.py                # Module notifikasi Telegram
├── docker-compose.batch.yml       # Docker compose config
├── requirements.txt
├── start.sh                       # Script untuk start (Ubuntu)
└── .env.example                   # Template environment variables
```

---

## Setup & Installation

### 1. Clone Repository

```bash
git clone <repository-url>
cd <project-directory>
```

### 2. Setup Environment Variables

```bash
# Copy template
cp .env.example .env
```

Edit file `.env` dan isi:

```env
AIRFLOW_UID=1000
POSTGRES_USER=airflow
POSTGRES_PASSWORD=your_password
POSTGRES_DB=airflow
AIRFLOW_FERNET_KEY=generate_random_key
AIRFLOW__WEBSERVER__USER_USERNAME=admin
AIRFLOW__WEBSERVER__USER_PASSWORD=admin123
PROJECT_DIR=/path/to/project
AIRFLOW__WEBSERVER__SECRET_KEY=generate_random_key
```

**Generate Keys:**
```bash
# Fernet Key
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# Secret Key
python -c "import secrets; print(secrets.token_urlsafe(32))"
```

### 3. Jalankan Airflow

#### Ubuntu/Linux:
```bash
bash ./start.sh
```

#### OS Lain (Manual):
```bash
export AIRFLOW_UID=$(id -u)
export AIRFLOW_GID=0
export _PIP_ADDITIONAL_REQUIREMENTS=$(cat requirements.txt | tr '\n' ' ')

docker compose -f docker-compose.batch.yml up -d --build
```

Tunggu beberapa menit sampai semua service running.

### 4. Buka Airflow UI

Akses: **http://localhost:8080**

Login dengan:
- Username: sesuai `.env` (default: `admin`)
- Password: sesuai `.env` (default: `admin123`)

---

## Konfigurasi

### Setup Airflow Variables

1. Di Airflow UI, klik **Admin → Variables**
2. Edit setiap variable dengan value yang benar:

| Variable | Isi dengan | Cara Dapat |
|----------|------------|------------|
| `SUPABASE_URL` | `https://xxxxx.supabase.co` | Dashboard Supabase → Settings → API |
| `SUPABASE_SECRET_KEY` | `eyJhbGci...` (service_role key) | Dashboard Supabase → Settings → API |
| `SUPABASE_BUCKET` | Nama bucket storage | Buat bucket di Supabase Storage (Dalam case kali ini scrap) |
| `TELEGRAM_BOT_TOKEN` | `123456:ABCdef...` | Chat [@BotFather](https://t.me/BotFather) di Telegram |
| `TELEGRAM_CHAT_ID` | `123456789` | Cara dapat di bawah ↓ |

**Cara Dapat Telegram Chat ID:**
1. Chat bot Anda dengan pesan apapun
2. Buka: `https://api.telegram.org/bot<BOT_TOKEN>/getUpdates`
3. Cari angka di `"chat":{"id":123456789}`

---

## Menjalankan Pipeline

### Enable DAG

1. Di Airflow UI, cari DAG `weather_jakarta_to_supabase`
2. Toggle switch di sebelah kiri DAG (dari OFF → ON)

DAG akan otomatis jalan setiap 6 jam.

### Trigger Manual

1. Klik nama DAG `weather_jakarta_to_supabase`
2. Klik tombol **▶️ Trigger DAG** di kanan atas
3. Confirm dengan klik **"Trigger"**

### Monitor Eksekusi

1. Klik nama DAG untuk lihat detail
2. Pilih **Graph** untuk lihat progress tiap task
3. Klik kotak task → **Log** untuk lihat detail
4. Hijau ✅ = sukses, Merah ❌ = error

---

## Monitoring

### Di Airflow UI

- **DAGs page**: Lihat status semua runs
- **Graph view**: Visual task dependencies
- **Task logs**: Klik task → Log untuk detail

### Notifikasi Telegram

Setiap run selesai, akan dapat notifikasi:

```
✅ Weather Data Pipeline Completed

📊 Files uploaded: 7/7
📈 Total rows: 168
📍 Location: Jakarta

🏷️ DAG: weather_jakarta_to_supabase
📅 Time: 2025-10-03 22:36:10
```
---

## Troubleshooting

### DAG Tidak Muncul di UI

- Tunggu 1-2 menit, Airflow scan folder `dags/` otomatis
- Cek **Browse → DAG Runs** untuk error parsing

### Upload ke Supabase Gagal

- Pastikan `SUPABASE_SECRET_KEY` pakai **service_role key**, bukan anon key
- Pastikan bucket sudah dibuat
- Cek logs di task **load_to_supabase**

### Tidak Dapat Notifikasi Telegram

- Test bot token di browser: `https://api.telegram.org/bot<TOKEN>/getMe`
- Pastikan sudah chat bot minimal 1x
- Cek task **send_telegram_notification_task** di logs

### Port 8080 Sudah Dipakai

Edit `docker-compose.batch.yml`, ganti port:
```yaml
ports:
  - "8081:8080"  # Akses jadi http://localhost:8081
```

---

## Stop Airflow

```bash
docker compose -f docker-compose.batch.yml down
```

Untuk hapus data juga (database & logs):
```bash
docker compose -f docker-compose.batch.yml down -v
```

---

**Tech Stack**: Airflow 3 • Python • Supabase • Docker