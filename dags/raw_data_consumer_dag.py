import pandas as pd
from datetime import datetime

from airflow.sdk import dag, task

from src.kafka.reddit.consumer import RedditConsumer
from src.kafka.stock.consumer import YfStockConsumer
from src.storage.minio_client import MinioClient
from src.utils.logging import log_dataframe
from src.config.settings import (
    RAW_DATA_PREFIX,
    REDDIT_BUCKET,
    STOCK_BUCKET,
)


@dag(
    dag_id="raw_data_consumer",
    description="Consume Kafka topics and store raw data in MinIO",
    tags=["kafka", "consumer", "raw", "minio"],
    start_date=datetime(2025, 1, 1),
    schedule="0 7 * * *",
    catchup=False,
)
def raw_data_consumer_dag():

    s3_client = MinioClient()

    @task
    def consume_reddit():
        consumer = RedditConsumer()
        df = consumer.consume()

        if df is None or df.empty:
            print("[RawConsumer] No Reddit data consumed")
            return

        df["created_utc"] = pd.to_datetime(df["created_utc"], utc=True)

        log_dataframe(df, name="RedditRaw")

        df = df.explode("tickers").dropna(subset=["tickers"])

        for (ticker, d), group in df.groupby(
            ["tickers", df["created_utc"].dt.date]
        ):
            object_path = (
                f"{RAW_DATA_PREFIX}/ticker={ticker}/date={d}/reddit_raw.jsonl"
            )

            s3_client.put_object(
                REDDIT_BUCKET,
                object_path,
                group.to_json(
                    orient="records",
                    lines=True,
                    date_format="iso",
                ).encode("utf-8"),
                content_type="application/json",
            )

            print(
                "[RawConsumer] Stored Reddit file | "
                f"ticker={ticker}, date={d}, rows={len(group)}"
            )

    @task
    def consume_stock():
        consumer = YfStockConsumer()
        df = consumer.consume()

        if df is None or df.empty:
            print("[RawConsumer] No Stock data consumed")
            return

        df["date"] = pd.to_datetime(df["date"])

        log_dataframe(df, name="StockRaw")

        for (ticker, d), group in df.groupby(
            ["ticker", df["date"].dt.date]
        ):
            object_path = (
                f"{RAW_DATA_PREFIX}/ticker={ticker}/date={d}/stock_raw.csv"
            )

            s3_client.put_object(
                STOCK_BUCKET,
                object_path,
                group.to_csv(index=False).encode("utf-8"),
            )

            print(
                "[RawConsumer] Stored Stock file | "
                f"ticker={ticker}, date={d}, rows={len(group)}"
            )

    consume_reddit()
    consume_stock()


raw_data_consumer_dag()
