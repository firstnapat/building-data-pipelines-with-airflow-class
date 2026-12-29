"""Lab 1: turn the ingest script into a DAG with the TaskFlow API."""
from datetime import datetime

from airflow.sdk import Variable, dag, task

BASE = "https://github.com/DataTalksClub/nyc-tlc-data/releases/download/yellow"


@dag(dag_id="lab1_ingest_yellow", schedule=None,
     start_date=datetime(2021, 1, 1), catchup=False, tags=["lab"])
def lab1_ingest_yellow():
    @task
    def build_url() -> str:
        month = Variable.get("yellow_month", default="2021-01")
        return f"{BASE}/yellow_tripdata_{month}.csv.gz"

    @task
    def ingest(url: str) -> int:
        from sqlalchemy import create_engine
        from ingest_yellow import ingest as load_csv  # dags/ingest_yellow.py

        # The password is in the code on purpose: Lab 2 moves it to a Connection
        engine = create_engine(
            "postgresql+psycopg2://airflow:airflow@postgres:5432/airflow")
        return load_csv(url, "yellow_taxi_trips", engine)

    @task
    def report(rows: int):
        print(f"loaded {rows:,} rows into yellow_taxi_trips")

    report(ingest(build_url()))      # build_url >> ingest >> report


lab1_ingest_yellow()
