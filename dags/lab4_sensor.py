"""Lab 4: operators and sensors (reschedule and deferrable).

Drop the file from another terminal while wait_for_file is waiting:
docker compose exec airflow-scheduler curl -sSL -o \
    /tmp/taxi/landing/yellow_tripdata_2021-01.csv.gz \
    https://github.com/DataTalksClub/nyc-tlc-data/releases/download/yellow/yellow_tripdata_2021-01.csv.gz

/tmp works here because LocalExecutor runs every task in the scheduler container.
With Celery or Kubernetes, use shared storage instead.
"""
import os
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.providers.standard.sensors.time_delta import TimeDeltaSensor
from airflow.sdk import dag

LANDING = "/tmp/taxi/landing"
FILE = f"{LANDING}/yellow_tripdata_2021-01.csv.gz"


@dag(dag_id="lab4_sensor", schedule=None,
     start_date=datetime(2021, 1, 1), catchup=False, tags=["lab"])
def lab4_sensor():
    prep = BashOperator(task_id="prep",
        bash_command=f"mkdir -p {LANDING} && rm -f {FILE}")
    wait_for_file = PythonSensor(task_id="wait_for_file",
        python_callable=lambda: os.path.exists(FILE),
        poke_interval=10, timeout=600, mode="reschedule")
    wait_30s = TimeDeltaSensor(task_id="wait_30s",
        delta=timedelta(seconds=30), deferrable=True)
    count_rows = BashOperator(task_id="count_rows",
        # the Airflow image has no gzip or zcat, so let Python read the .gz (-1: header)
        bash_command="python -c 'import gzip, sys; "
                     f"print(sum(1 for _ in gzip.open(sys.argv[1])) - 1)' {FILE}")
    prep >> [wait_for_file, wait_30s] >> count_rows


lab4_sensor()
