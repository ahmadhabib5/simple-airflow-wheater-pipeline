from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from datetime import datetime, timedelta
import requests
import pandas as pd
from supabase import create_client, Client
import os
import logging

# Import TelegramNotifier dari module yang sudah ada
# Pastikan file TelegramNotifier.py ada di folder dags atau di PYTHONPATH
from helpers import send_telegram_notification

# -------------------------------
# Konfigurasi dari Airflow Variables
# -------------------------------
SUPABASE_URL = Variable.get("SUPABASE_URL", default_var="https://xxxx.supabase.co")
SUPABASE_SECRET_KEY = Variable.get("SUPABASE_SECRET_KEY", default_var="xxxx-xxxxx")
BUCKET_NAME = Variable.get("SUPABASE_BUCKET", default_var="xxxxx")
BOT_TOKEN = Variable.get("BOT_TOKEN")
CHAT_ID = Variable.get("CHAT_ID")

# Konfigurasi lokasi
LAT, LON = -6.2, 106.8  # Jakarta

# Default arguments untuk DAG
default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Definisi DAG
with DAG(
    dag_id='weather_jakarta_to_supabase',
    default_args=default_args,
    description='Extract weather data from Open-Meteo API and load to Supabase',
    schedule='0 */6 * * *',
    catchup=False,
    tags=['weather', 'supabase', 'etl'],
) as dag:

    @task()
    def extract_weather_data():
        """
        Task 1: Extract data cuaca dari Open-Meteo API
        Returns: JSON response dari API
        """
        logging.info(f"Fetching weather data for Jakarta (lat={LAT}, lon={LON})")
        
        url = (
            f"https://api.open-meteo.com/v1/forecast"
            f"?latitude={LAT}&longitude={LON}&hourly=temperature_2m,relative_humidity_2m,windspeed_10m"
        )
        
        try:
            response = requests.get(url, timeout=60)
            response.raise_for_status()
            data = response.json()
            
            logging.info(f"Successfully fetched weather data")
            return data
            
        except requests.exceptions.RequestException as e:
            print(response)
            logging.error(f"Failed to fetch weather data: {str(e)}")
            raise

    @task()
    def transform_weather_data(raw_data: dict):
        """
        Task 2: Transform JSON nested menjadi tabular DataFrame
        Args:
            raw_data: JSON response dari API
        Returns: Dictionary dengan data yang sudah ditransform per hari
        """
        logging.info("Transforming weather data to DataFrame")
        
        try:
            # Extract hourly data
            hourly = raw_data.get("hourly", {})
            df = pd.DataFrame(hourly)
            
            # Normalisasi datetime
            df["time"] = pd.to_datetime(df["time"])
            
            # Group by date untuk splitting
            grouped_data = {}
            for day, group in df.groupby(df["time"].dt.date):
                day_str = str(day)
                # IMPORTANT: Convert Timestamp ke string untuk XCom serialization
                group_copy = group.copy()
                group_copy["time"] = group_copy["time"].dt.strftime('%Y-%m-%d %H:%M:%S')
                grouped_data[day_str] = group_copy.to_dict('records')
            
            logging.info(f"Successfully transformed data for {len(grouped_data)} days")
            return grouped_data
            
        except Exception as e:
            logging.error(f"Failed to transform data: {str(e)}")
            raise

    @task()
    def load_to_supabase(transformed_data: dict):
        """
        Task 3: Load data ke Supabase Storage dalam format parquet
        Args:
            transformed_data: Dictionary berisi data per hari
        Returns: Upload summary
        """
        logging.info("Loading data to Supabase Storage")
        
        try:
            # Inisialisasi Supabase client
            supabase: Client = create_client(SUPABASE_URL, SUPABASE_SECRET_KEY)
            
            upload_results = []
            temp_dir = "/tmp/weather_parquet"
            os.makedirs(temp_dir, exist_ok=True)
            
            for day_str, records in transformed_data.items():
                # Convert back to DataFrame
                df = pd.DataFrame(records)
                # Convert string time back to datetime
                df["time"] = pd.to_datetime(df["time"])
                
                # Save to parquet
                filename = f"weather_jakarta_{day_str}.parquet"
                local_path = os.path.join(temp_dir, filename)
                df.to_parquet(local_path, index=False)
                
                # Upload to Supabase
                storage_path = f"openmeteo/{filename}"
                
                try:
                    with open(local_path, "rb") as f:
                        # Hapus file lama jika ada (optional)
                        try:
                            supabase.storage.from_(BUCKET_NAME).remove([storage_path])
                        except:
                            pass  # File tidak ada, skip
                        
                        # Upload file baru
                        res = supabase.storage.from_(BUCKET_NAME).upload(
                            storage_path, 
                            f,
                            file_options={"content-type": "application/octet-stream"}
                        )
                        
                    upload_results.append({
                        "file": filename,
                        "path": storage_path,
                        "status": "success",
                        "rows": len(df)
                    })
                    logging.info(f"Uploaded: {storage_path} ({len(df)} rows)")
                    
                except Exception as upload_error:
                    upload_results.append({
                        "file": filename,
                        "path": storage_path,
                        "status": "failed",
                        "error": str(upload_error)
                    })
                    logging.error(f"Failed to upload {filename}: {str(upload_error)}")
                
                # Cleanup local file
                if os.path.exists(local_path):
                    os.remove(local_path)
            
            # Cleanup temp directory
            if os.path.exists(temp_dir):
                os.rmdir(temp_dir)
            
            success_count = sum(1 for r in upload_results if r["status"] == "success")
            total_rows = sum(r.get("rows", 0) for r in upload_results if r["status"] == "success")
            
            summary = {
                "total_files": len(upload_results),
                "success": success_count,
                "failed": len(upload_results) - success_count,
                "total_rows": total_rows,
                "details": upload_results
            }
            
            logging.info(f"Upload complete: {success_count}/{len(upload_results)} files uploaded")
            return summary
            
        except Exception as e:
            logging.error(f"Failed to load data to Supabase: {str(e)}")
            raise

    @task()
    def send_telegram_notification_task(upload_summary: dict):
        """
        Task 4: Kirim notifikasi ke Telegram
        Args:
            upload_summary: Summary dari upload process
        """
        logging.info("Sending Telegram notification")
        
        try:
            # Format message
            success_count = upload_summary.get("success", 0)
            total_files = upload_summary.get("total_files", 0)
            total_rows = upload_summary.get("total_rows", 0)
            failed_count = upload_summary.get("failed", 0)
            
            if failed_count == 0:
                message = (
                    f"<b>Weather Data Pipeline Completed</b>\n\n"
                    f"📊 Files uploaded: {success_count}/{total_files}\n"
                    f"📈 Total rows: {total_rows:,}\n"
                    f"📍 Location: Jakarta"
                )
                message_type = "success"
            else:
                message = (
                    f"<b>Weather Data Pipeline Completed with Errors</b>\n\n"
                    f"✅ Success: {success_count}\n"
                    f"❌ Failed: {failed_count}\n"
                    f"📈 Total rows: {total_rows:,}\n"
                    f"📍 Location: Jakarta"
                )
                message_type = "warning"
            
            # Kirim notifikasi menggunakan TelegramNotifier
            send_telegram_notification(
                message=message,
                bot_token=BOT_TOKEN,
                chat_id=CHAT_ID,
                message_type=message_type,
                dag=dag.dag_id
            )
            
            logging.info("Telegram notification sent successfully")
            
        except Exception as e:
            logging.error(f"Failed to send Telegram notification: {str(e)}")
            # Tidak raise error karena notifikasi gagal tidak perlu menggagalkan pipeline

    # Define task dependencies
    raw_data = extract_weather_data()
    transformed_data = transform_weather_data(raw_data)
    upload_summary = load_to_supabase(transformed_data)
    send_telegram_notification_task(upload_summary)