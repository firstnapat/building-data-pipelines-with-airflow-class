"""Load NYC Yellow Cab trips (January 2021) into Postgres with pandas + SQLAlchemy.

This file has no DAG. It is in dags/ so that the labs can import ingest().

Run: docker compose exec airflow-scheduler python dags/ingest_yellow.py
"""
import pandas as pd
from sqlalchemy import create_engine, text

URL = ("https://github.com/DataTalksClub/nyc-tlc-data/releases/"
       "download/yellow/yellow_tripdata_2021-01.csv.gz")
DTYPE = {"VendorID": "Int64", "passenger_count": "Int64",
         "trip_distance": "float64", "RatecodeID": "Int64",
         "store_and_fwd_flag": "string", "PULocationID": "Int64",
         "DOLocationID": "Int64", "payment_type": "Int64",
         "fare_amount": "float64", "extra": "float64",
         "mta_tax": "float64", "tip_amount": "float64",
         "tolls_amount": "float64", "improvement_surcharge": "float64",
         "total_amount": "float64", "congestion_surcharge": "float64"}
DATES = ["tpep_pickup_datetime", "tpep_dropoff_datetime"]


def ingest(url: str, table: str, engine) -> int:
    """Replace `table` with the CSV at `url` (a URL or a local path); return the row count."""
    rows = 0
    chunks = pd.read_csv(url, dtype=DTYPE, parse_dates=DATES,
                         iterator=True, chunksize=100_000)
    for i, df in enumerate(chunks):
        if i == 0:   # create an empty table from the column types
            with engine.begin() as conn:
                # CASCADE: also drops the view that Lab 8 builds on this table.
                # Without it, ingesting again after Lab 8 fails.
                conn.execute(text(f'DROP TABLE IF EXISTS "{table}" CASCADE'))
            df.head(0).to_sql(table, engine, if_exists="fail", index=False)
        df.to_sql(table, engine, if_exists="append", index=False)
        rows += len(df)
        print(f"{rows:,} rows so far", flush=True)
    return rows


if __name__ == "__main__":
    engine = create_engine(
        "postgresql+psycopg2://airflow:airflow@postgres:5432/airflow")
    print(ingest(URL, "yellow_taxi_trips", engine), "rows")
