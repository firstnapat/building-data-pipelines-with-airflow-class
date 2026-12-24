"""Lab 8: check data quality before loading (quality gate). Logical date: 2021-01-02.

The first run fails on purpose: the raw table has empty passenger_count values and
negative fares. Change TABLE to "yellow_taxi_clean" and trigger again.
"""
from datetime import datetime

from airflow.providers.common.sql.operators.sql import (
    SQLColumnCheckOperator, SQLExecuteQueryOperator, SQLTableCheckOperator)
from airflow.sdk import dag

DAY = "tpep_pickup_datetime::date = '{{ ds }}'"
TABLE = "yellow_taxi_trips"            # fix: "yellow_taxi_clean"


@dag(dag_id="lab8_quality", schedule=None,
     start_date=datetime(2021, 1, 1), catchup=False, tags=["lab"])
def lab8_quality():
    make_clean = SQLExecuteQueryOperator(task_id="make_clean",
        conn_id="lab_pg", sql="""
        CREATE OR REPLACE VIEW yellow_taxi_clean AS
        SELECT * FROM yellow_taxi_trips
        WHERE passenger_count IS NOT NULL AND fare_amount >= 0""")

    check_rows = SQLTableCheckOperator(task_id="check_rows",
        conn_id="lab_pg", table=TABLE, partition_clause=DAY,
        checks={"has_rows": {"check_statement": "COUNT(*) > 0"}})

    check_columns = SQLColumnCheckOperator(task_id="check_columns",
        conn_id="lab_pg", table=TABLE, partition_clause=DAY,
        column_mapping={
            "passenger_count": {"null_check": {"equal_to": 0}},
            "fare_amount": {"min": {"geq_to": 0}}})

    load_daily = SQLExecuteQueryOperator(task_id="load_daily",
        conn_id="lab_pg", sql="""
        CREATE TABLE IF NOT EXISTS yellow_daily
          (trip_date date, trips int, revenue numeric);
        DELETE FROM yellow_daily WHERE trip_date = '{{ ds }}';
        INSERT INTO yellow_daily SELECT '{{ ds }}', COUNT(*),
          SUM(total_amount) FROM yellow_taxi_clean WHERE """ + DAY)

    make_clean >> [check_rows, check_columns] >> load_daily   # quality gate


lab8_quality()
