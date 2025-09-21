import gzip
import datetime as dt
from tempfile import NamedTemporaryFile

import requests
import pandas as pd
from airflow.providers.amazon.aws.hooks.s3 import S3Hook


def download_dataset(year_month: str):
    url = (
        f'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year_month}.parquet'
    )
    response = requests.get(url, stream=True)
    response.raise_for_status()

    s3 = S3Hook('minio_s3')

    s3_path = f's3://nyc-yellow-taxi-raw-data/yellow_tripdata_{year_month}.parquet'
    bucket, key = s3.parse_s3_url(s3_path)

    with NamedTemporaryFile('wb', delete=False) as f:
        for chunk in response.iter_content(chunk_size=8192):
            f.write(chunk)
    s3.load_file(f.name, key, bucket, replace=True, gzip=True)

    return s3_path


def convert_to_parquet(year_month: str, s3_path: str):
    s3 = S3Hook('minio_s3')

    # Парсим source
    src_bucket, src_key = s3.parse_s3_url(s3_path)

    # Формируем новый путь (папка parquet, но всё ещё CSV)
    dest_s3_path = f"s3://nyc-yellow-taxi-parquet-data/yellow_tripdata_{year_month}.parquet"
    dest_bucket, dest_key = s3.parse_s3_url(dest_s3_path)

    # Копируем объект внутри S3
    s3.get_conn().copy_object(
        CopySource={'Bucket': src_bucket, 'Key': src_key},
        Bucket=dest_bucket,
        Key=dest_key,
    )

    return dest_s3_path
