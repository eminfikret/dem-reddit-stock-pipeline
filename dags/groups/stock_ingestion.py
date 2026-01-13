import pandas as pd
from datetime import date, timedelta
from airflow.sdk import task, task_group

from src.utils.logging import log_dataframe
from src.config.settings import (
    FALLBACK_DAYS,
    METADATA_PATH,
    RAW_DATA_PREFIX,
    STOCK_BUCKET,
    STOCK_TICKERS
)
from src.storage.minio_client import MinioClient
from src.kafka.stock.producer import YfStockProducer
from src.kafka.stock.consumer import YfStockConsumer


@task_group(group_id="stock_ingestion")
def stock_ingestion_group():
    """
    Stock ingestion pipeline:
    - ensure bucket
    - read last ingested date
    - produce stock data to Kafka
    - consume from Kafka
    - store raw CSVs in MinIO
    """
    s3_client = MinioClient()

    @task
    def ensure_bucket():
        s3_client.ensure_bucket(STOCK_BUCKET)
        print(f"[StockIngestion] Bucket ensured: {STOCK_BUCKET}")

    @task
    def get_last_ingested_date() -> date:
        data = s3_client.get_object(STOCK_BUCKET, METADATA_PATH)

        if not data:
            fallback = date.today() - timedelta(days=FALLBACK_DAYS)
            print(
                "[StockIngestion] No metadata found. "
                f"Using fallback start date: {fallback}"
            )
            return fallback

        try:
            value = date.fromisoformat(data.decode("utf-8").strip())
            print(f"[StockIngestion] Last ingested date: {value}")
            return value
        except Exception:
            fallback = date.today() - timedelta(days=FALLBACK_DAYS)
            print(
                "[StockIngestion] Invalid metadata. "
                f"Using fallback start date: {fallback}"
            )
            return fallback

    @task
    def run_stock_producer(start_date: date) -> date:
        producer = YfStockProducer()

        latest_date = producer.produce(
            tickers=STOCK_TICKERS,
            start_date=start_date,
            end_date=date.today() - timedelta(days=1),
        )

        print(
            "[StockIngestion] Producer finished. "
            f"Latest produced date: {latest_date}"
        )

        return latest_date

    @task
    def write_metadata(latest_date: date):
        s3_client.put_object(
            STOCK_BUCKET,
            METADATA_PATH,
            latest_date.strftime("%Y-%m-%d").encode("utf-8"),
            content_type="text/plain",
        )
        print(f"[StockIngestion] Metadata updated to {latest_date}")

    @task
    def consume_and_store_stock():
        consumer = YfStockConsumer()
        df = consumer.consume()

        if df is None or df.empty:
            print("[StockIngestion] No stock data consumed")
            return

        df["date"] = pd.to_datetime(df["date"])

        log_dataframe(df, name="StockRaw")

        for (ticker, d), group in df.groupby(
            ["ticker", df["date"].dt.date]
        ):
            object_path = f"{RAW_DATA_PREFIX}/ticker={ticker}/date={d}/stock_raw.csv"

            s3_client.put_object(
                STOCK_BUCKET,
                object_path,
                group.to_csv(index=False).encode("utf-8"),
            )

            print(
                "[StockIngestion] Stored file | "
                f"ticker={ticker}, date={d}, rows={len(group)}"
            )

    ensure = ensure_bucket()
    last_date = get_last_ingested_date()
    produced_date = run_stock_producer(last_date)
    consume = consume_and_store_stock()
    write = write_metadata(produced_date)

    ensure >> last_date
    last_date >> produced_date
    produced_date >> consume
    consume >> write

