"""Lab 5: Jinja templates, macros and XCom. Trigger with logical date 2021-01-15."""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

BASE = "https://github.com/DataTalksClub/nyc-tlc-data/releases/download/yellow"
MONTH = "{{ macros.ds_format(ds, '%Y-%m-%d', '%Y-%m') }}"  # -> 2021-01


@dag(dag_id="lab5_template", schedule=None,
     start_date=datetime(2021, 1, 1), catchup=False, tags=["lab"])
def lab5_template():
    download = BashOperator(
        task_id="download",
        # -f: fail on HTTP 404 instead of saving the error page as a .gz
        bash_command=f"mkdir -p /tmp/taxi && curl -fsSL "
                     f"-o /tmp/taxi/yellow_{MONTH}.csv.gz "
                     f"{BASE}/yellow_tripdata_{MONTH}.csv.gz")

    @task
    def summarize(ds=None) -> dict:
        import pandas as pd

        path = f"/tmp/taxi/yellow_{ds[:7]}.csv.gz"
        rows = sum(len(c) for c in pd.read_csv(path, chunksize=100_000))
        return {"month": ds[:7], "path": path, "rows": rows}  # small -> XCom

    @task
    def report(summary: dict):
        print(f"{summary['month']}: {summary['rows']:,} rows")

    summary = summarize()
    download >> summary          # read the file only after it is downloaded
    report(summary)


lab5_template()
