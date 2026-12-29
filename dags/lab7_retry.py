"""Lab 7: retries, execution_timeout and on_failure_callback."""
import os
import urllib.request
from datetime import datetime, timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

URL = ("https://github.com/DataTalksClub/nyc-tlc-data/releases/"
       "download/yellow/yellow_tripdata_2021-01.csv.gz")


def notify_failure(context):
    ti = context["task_instance"]
    print(f"ALERT: {ti.task_id} failed after try {ti.try_number}")


@dag(dag_id="lab7_retry", schedule=None, start_date=datetime(2021, 1, 1),
     catchup=False, tags=["lab"],
     default_args={"retries": 2, "retry_delay": timedelta(seconds=10),
                   "on_failure_callback": notify_failure})
def lab7_retry():
    @task
    def download(ti=None) -> str:
        if ti.try_number < 3:               # simulate a dropped download
            raise ConnectionError(f"cut off on try {ti.try_number}")
        os.makedirs("/tmp/taxi", exist_ok=True)
        path = "/tmp/taxi/yellow_tripdata_2021-01.csv.gz"
        urllib.request.urlretrieve(URL, path)
        return path

    @task(execution_timeout=timedelta(minutes=10))     # try seconds=5
    def ingest(path: str) -> int:
        from ingest_yellow import ingest as load_csv

        hook = PostgresHook(postgres_conn_id="lab_pg")
        return load_csv(path, "yellow_taxi_trips", hook.get_sqlalchemy_engine())

    ingest(download())


lab7_retry()
