
from datetime import datetime, timedelta
import os
import requests

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator


# Configuration
DATA_DIR = "/opt/spark-data"
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/"

# Production mode
LAG_MONTHS = 1


def download_file(**context):

    # 1. Determine previous month
    interval_end = context["data_interval_end"]

    total_months = (
        interval_end.year * 12
        + interval_end.month - 1
        - LAG_MONTHS
    )

    year = total_months // 12
    month = total_months % 12 + 1

    # 2. Build filename and paths
    filename = f"yellow_tripdata_{year}-{month:02d}.parquet"

    url = BASE_URL + filename
    output_path = os.path.join(DATA_DIR, filename)
    tmp_path = output_path + ".tmp"

    os.makedirs(DATA_DIR, exist_ok=True)

    # 3. Skip if already downloaded
    if os.path.exists(output_path) and os.path.getsize(output_path) > 0:
        print(f"Already downloaded: {output_path}")
        return output_path

    headers = {
        "User-Agent": "Mozilla/5.0",
        "Accept": "*/*"
    }

    print(f"Downloading: {url}")

    try:
        # 4. Download file progressively
        with requests.get(
            url,
            headers=headers,
            stream=True,
            timeout=(30, 600)
        ) as response:

            if response.status_code == 404:
                raise FileNotFoundError(
                    f"TLC data not published yet: {url}"
                )

            response.raise_for_status()

            with open(tmp_path, "wb") as f:
                for chunk in response.iter_content(
                    chunk_size=1024 * 1024
                ):
                    if chunk:
                        f.write(chunk)

        # 5. Check downloaded file
        if (
            not os.path.exists(tmp_path)
            or os.path.getsize(tmp_path) == 0
        ):
            raise ValueError("Downloaded file is empty")

        # 6. Move temporary file to final location
        os.replace(tmp_path, output_path)

        size_mb = os.path.getsize(output_path) / (1024 * 1024)

        print("Download successful!")
        print(f"File: {output_path}")
        print(f"Size: {size_mb:.2f} MB")

        return output_path

    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


# Airflow DAG
with DAG(
    dag_id="nyc_taxi_monthly_download",

    start_date=datetime(2025, 1, 1),

    # Every first day of the month at 06:00
    schedule="0 6 1 * *",

    catchup=False,

    default_args={
        "retries": 10,
        "retry_delay": timedelta(days=1)
    },

    max_active_runs=1,

    tags=["nyc-taxi", "batch", "download"],

) as dag:

    download_taxi_data = PythonOperator(
        task_id="download_taxi_data",
        python_callable=download_file,
    )
