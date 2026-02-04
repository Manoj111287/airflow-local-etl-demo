from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import os

RAW_FILE = "/opt/airflow/local_data/raw_data.txt"
TRANSFORMED_FILE = "/opt/airflow/local_data/transformed_data.txt"

default_args = {
    "owner": "manoj-airflow",
    "depends_on_past": False,
    "start_date" : datetime(2025,1,1),
    "retries": 0
}

with DAG(
    dag_id="daily_etl_dag",
    default_args=default_args,
    schedule="@once",
    catchup=False
) as dag:

    def extract():
        data = ["apple", "google", "meta", "micro"]

        with open(RAW_FILE, "w") as f:
            for item in data:
                f.write(item + "\n")

        print(f"Extracted data written to {RAW_FILE}")

    def transform():
        with open(RAW_FILE, "r") as f:
            items = f.readlines()

        transformed = [item.strip().upper() for item in items]

        with open(TRANSFORMED_FILE, "w") as f:
            for item in transformed:
                f.write(item + "\n")

        print(f"Transformed data written to {TRANSFORMED_FILE}")

    def load():
        with open(TRANSFORMED_FILE, "r") as f:
            final_data = f.readlines()

        print("Loaded data:")
        for row in final_data:
            print(row.strip())

    extract_task = PythonOperator(
        task_id="extract_task",
        python_callable=extract,
    )

    transform_task = PythonOperator(
        task_id="transform_task",
        python_callable=transform,
    )

    load_task = PythonOperator(
        task_id="load_task",
        python_callable=load,
    )

    extract_task >> transform_task >> load_task
