"""Lab 3: schedule, data interval, backfill and idempotency.

Backfill the first five days:
docker compose exec airflow-scheduler airflow backfill create \
    --dag-id lab3_daily_trips --from-date 2021-01-01 --to-date 2021-01-05
"""
from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import CronDataIntervalTimetable, dag


@dag(dag_id="lab3_daily_trips",
     # @daily with a data interval: each run covers one full day
     schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
     start_date=datetime(2021, 1, 1), end_date=datetime(2021, 1, 31),
     catchup=False, max_active_runs=2, tags=["lab"])
def lab3_daily_trips():
    # A backfill starts up to 10 runs at once (max_active_runs does not limit it).
    # max_active_tis_per_dag=1 loads one day at a time: otherwise the first runs
    # all try to create yellow_daily together, and all but one of them fail.
    SQLExecuteQueryOperator(task_id="load_daily", conn_id="lab_pg",
                            max_active_tis_per_dag=1, sql="""
      CREATE TABLE IF NOT EXISTS yellow_daily
        (trip_date date, trips int, revenue numeric);
      DELETE FROM yellow_daily WHERE trip_date = '{{ ds }}';
      INSERT INTO yellow_daily
      SELECT '{{ ds }}', COUNT(*), SUM(total_amount)
      FROM yellow_taxi_trips
      WHERE tpep_pickup_datetime >= '{{ data_interval_start }}'
        AND tpep_pickup_datetime <  '{{ data_interval_end }}';""")


lab3_daily_trips()
