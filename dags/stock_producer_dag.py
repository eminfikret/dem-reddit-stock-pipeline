from datetime import datetime, date, timedelta

from airflow.sdk import dag, task

from src.kafka.stock.producer import YfStockProducer
from src.storage.minio_client import MinioClient
from src.config.settings import (
    STOCK_BUCKET,
    METADATA_PATH,
    FALLBACK_DAYS,
    STOCK_TICKERS,
)


@dag(
    dag_id="stock_producer",
    description="Produce stock price data to Kafka",
    tags=["kafka", "producer", "stock", "ingestion"],
    start_date=datetime(2025, 1, 1),
    schedule="0 6 * * *",
    catchup=False,
)
def stock_producer_dag():

    s3_client = MinioClient()

    @task
    def ensure_bucket():
        s3_client.ensure_bucket(STOCK_BUCKET)
        print(f"[StockProducer] Bucket ensured: {STOCK_BUCKET}")

    @task
    def get_last_ingested_date() -> date:
        data = s3_client.get_object(STOCK_BUCKET, METADATA_PATH)

        if not data:
            fallback = date.today() - timedelta(days=FALLBACK_DAYS)
            print(
                "[StockProducer] No metadata found. "
                f"Using fallback date: {fallback}"
            )
            return fallback

        try:
            last_date = date.fromisoformat(data.decode("utf-8").strip())
            print(f"[StockProducer] Last ingested date: {last_date}")
            return last_date
        except Exception:
            fallback = date.today() - timedelta(days=FALLBACK_DAYS)
            print(
                "[StockProducer] Invalid metadata. "
                f"Using fallback date: {fallback}"
            )
            return fallback

    @task
    def produce_stock_data(start_date: date) -> date:
        producer = YfStockProducer()

        latest_date = producer.produce(
            tickers=STOCK_TICKERS,
            start_date=start_date,
            end_date=date.today() - timedelta(days=1),
        )

        print(
            "[StockProducer] Producer finished. "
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
        print(f"[StockProducer] Metadata updated to {latest_date}")

    ensure = ensure_bucket()
    last_date = get_last_ingested_date()
    produced_date = produce_stock_data(last_date)
    write = write_metadata(produced_date)

    ensure >> last_date >> produced_date >> write


stock_producer_dag()
