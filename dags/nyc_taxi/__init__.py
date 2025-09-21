from datetime import datetime

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context
from airflow.providers.http.operators.http import SimpleHttpOperator
from .functions import download_dataset, convert_to_parquet

default_args = {
    'owner': 'airflow',
}


@dag(default_args=default_args,
     schedule_interval='@monthly',
     start_date=datetime(2025, 1, 1),
     catchup=False,
)
def nyc_taxi_dataset_dag():

    check_file = SimpleHttpOperator(
        method='HEAD',
        endpoint='trip-data/yellow_tripdata_{{ execution_date.strftime("%Y-%m") }}.parquet',
        task_id='check_file',
        http_conn_id='nyc_taxi_http',
    )

    @task
    def download_file():
        context = get_current_context()
        return download_dataset(context['execution_date'].strftime('%Y-%m'))

    @task
    def to_parquet(file_path: str):
        context = get_current_context()
        return convert_to_parquet(context['execution_date'].strftime('%Y-%m'), file_path)

    file_path = download_file()
    parquet_file_path = to_parquet(file_path)

    check_file >> file_path >> parquet_file_path


nyc_dag = nyc_taxi_dataset_dag()
