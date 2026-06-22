# Project 3 — ETL Pipeline with Apache Airflow

Internship Big Data Project by Aayush

## What this project does
- Extracts car showroom data and saves as JSON
- Transforms data — adds category, converts brand to uppercase, calculates price in lakhs
- Loads final data into CSV file
- Fully automated pipeline using Apache Airflow DAG
- Scheduled to run daily

## ETL Flow
Extract → Transform → Load

## Files
- `dags/etl_pipeline.py` — Airflow DAG with ETL logic
- `docker-compose.yml` — Airflow setup with Docker
- `data/` — Generated data files (raw, transformed, final)

## How to run
1. Install Docker Desktop
2. Run: docker-compose up -d
3. Open: http://localhost:8081
4. Login: admin / admin123
5. Trigger: cars_etl_pipeline DAG

## Tech Stack
- Apache Airflow 2.7.0
- Docker
- Python 3.8
- PostgreSQL