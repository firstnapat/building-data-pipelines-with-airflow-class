"""Lab 6: branching, short-circuit, trigger rules and dynamic task mapping.

Trigger with logical date 2021-01-02 (Saturday), 2021-01-04 (Monday)
and 2021-03-01 (no trips in the table).
"""
from datetime import datetime

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task


def count(where: str, params: tuple) -> int:      # Connection lab_pg
    sql = f"SELECT COUNT(*) FROM yellow_taxi_trips WHERE {where}"
    return PostgresHook(postgres_conn_id="lab_pg").get_first(
        sql, parameters=params)[0]


@dag(dag_id="lab6_branch", schedule=None,
     start_date=datetime(2021, 1, 1), catchup=False, tags=["lab"])
def lab6_branch():
    @task.branch
    def choose(logical_date=None) -> str:      # the run's date, not now()
        return ("weekday_path" if logical_date.weekday() < 5
                else "weekend_path")

    weekday_path = EmptyOperator(task_id="weekday_path")
    weekend_path = EmptyOperator(task_id="weekend_path")
    join = EmptyOperator(task_id="join",
                         trigger_rule="none_failed_min_one_success")

    @task.short_circuit
    def has_trips(ds=None) -> bool:
        return count("tpep_pickup_datetime::date = %s", (ds,)) > 0

    @task
    def by_payment(payment_type: int, ds=None) -> int:
        return count("payment_type = %s AND "
                     "tpep_pickup_datetime::date = %s", (payment_type, ds))

    choose() >> [weekday_path, weekend_path] >> join
    join >> has_trips() >> by_payment.expand(payment_type=[1, 2, 3, 4])


lab6_branch()
