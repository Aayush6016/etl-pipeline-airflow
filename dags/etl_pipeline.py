from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import csv
import json
import os

# ── DEFAULT ARGS ─────────────────────────────────
default_args = {
    'owner': 'aayush',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# ── EXTRACT ──────────────────────────────────────
def extract():
    cars = [
        {"id": 1, "brand": "Toyota",   "model": "Fortuner", "price": 3200000, "fuel": "Diesel",   "city": "Delhi"},
        {"id": 2, "brand": "Honda",    "model": "City",     "price": 1200000, "fuel": "Petrol",   "city": "Mumbai"},
        {"id": 3, "brand": "Hyundai",  "model": "Creta",    "price": 1500000, "fuel": "Petrol",   "city": "Pune"},
        {"id": 4, "brand": "Tata",     "model": "Nexon EV", "price": 1800000, "fuel": "Electric", "city": "Bangalore"},
        {"id": 5, "brand": "Mahindra", "model": "XUV700",   "price": 2100000, "fuel": "Diesel",   "city": "Chennai"},
        {"id": 6, "brand": "Kia",      "model": "Seltos",   "price": 1400000, "fuel": "Petrol",   "city": "Delhi"},
    ]
    os.makedirs("/opt/airflow/data", exist_ok=True)
    with open("/opt/airflow/data/raw_cars.json", "w") as f:
        json.dump(cars, f)
    print(f"✅ Extracted {len(cars)} car records")

# ── TRANSFORM ────────────────────────────────────
def transform():
    with open("/opt/airflow/data/raw_cars.json", "r") as f:
        cars = json.load(f)

    transformed = []
    for c in cars:
        if c["price"] >= 2000000:
            category = "Luxury"
        elif c["price"] >= 1500000:
            category = "Mid-Range"
        else:
            category = "Budget"

        transformed.append({
            "id": c["id"],
            "brand": c["brand"].upper(),
            "model": c["model"],
            "price": c["price"],
            "fuel": c["fuel"],
            "city": c["city"],
            "category": category,
            "price_in_lakhs": round(c["price"] / 100000, 1)
        })

    with open("/opt/airflow/data/transformed_cars.json", "w") as f:
        json.dump(transformed, f)
    print(f"✅ Transformed {len(transformed)} records")

# ── LOAD ─────────────────────────────────────────
def load():
    with open("/opt/airflow/data/transformed_cars.json", "r") as f:
        cars = json.load(f)

    with open("/opt/airflow/data/final_cars.csv", "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["id","brand","model","price","fuel","city","category","price_in_lakhs"])
        writer.writeheader()
        writer.writerows(cars)

    print(f"✅ Loaded {len(cars)} records to CSV")
    for c in cars:
        print(f"  {c['brand']} {c['model']} | ₹{c['price_in_lakhs']}L | {c['category']}")

# ── DAG ──────────────────────────────────────────
with DAG(
    dag_id="cars_etl_pipeline",
    default_args=default_args,
    description="ETL Pipeline - Car Showroom Data",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load,
    )

    extract_task >> transform_task >> load_task