"""Lab 2: explore the UI, clear a failed task, and use Connections, Variables and Pools.

Before you trigger: create the pool lab_pool (1 slot) in Admin > Pools.
The first run fails on purpose, because the Connection lab_pg does not exist yet.
"""
from datetime import datetime

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Variable, dag, task

BASE = "https://github.com/DataTalksClub/nyc-tlc-data/releases/download/yellow"


@dag(dag_id="lab2_ui_admin", schedule=None,
     start_date=datetime(2021, 1, 1), catchup=False, tags=["lab"])
def lab2_ui_admin():
    @task
    def build_url() -> str:
        month = Variable.get("yellow_month", default="2021-01")
        return f"{BASE}/yellow_tripdata_{month}.csv.gz"

    @task(pool="lab_pool")
    def ingest(url: str) -> int:
        from ingest_yellow import ingest as load_csv

        # login and password now live in Admin > Connections
        hook = PostgresHook(postgres_conn_id="lab_pg")
        engine = hook.get_sqlalchemy_engine()
        return load_csv(url, "yellow_taxi_trips", engine)

    @task
    def report(rows: int):
        print(f"loaded {rows:,} rows into yellow_taxi_trips")

    report(ingest(build_url()))


lab2_ui_admin()
