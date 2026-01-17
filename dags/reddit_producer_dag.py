from datetime import datetime, date, timedelta
from airflow.sdk import dag, task

from src.kafka.reddit.producer import RedditProducer
from src.storage.minio_client import MinioClient
from src.config.settings import (
    REDDIT_BUCKET,
    METADATA_PATH,
    FALLBACK_DAYS,
    TARGET_SUBREDDITS,
    TICKER_KEYWORDS,
)

@dag(
    dag_id="reddit_producer",
    tags=["kafka", "producer", "reddit", "ingestion"],
    start_date=datetime(2025, 1, 1),
    schedule="0 6 * * *",
    catchup=False,
)
def reddit_producer_dag():

    s3 = MinioClient()

    @task
    def ensure_bucket():
        s3.ensure_bucket(REDDIT_BUCKET)

    @task
    def get_last_date() -> date:
        data = s3.get_object(REDDIT_BUCKET, METADATA_PATH)
        if not data:
            return date.today() - timedelta(days=FALLBACK_DAYS)
        return date.fromisoformat(data.decode())

    @task
    def produce_reddit_data(start_date: date) -> date:
        producer = RedditProducer()
        return producer.produce(
            subreddits=TARGET_SUBREDDITS,
            ticker_keywords=TICKER_KEYWORDS,
            start_date=start_date,
        )

    @task
    def write_metadata(latest: date):
        s3.put_object(
            REDDIT_BUCKET,
            METADATA_PATH,
            latest.strftime("%Y-%m-%d").encode(),
            content_type="text/plain",
        )

    ensure = ensure_bucket()
    last_date = get_last_date()
    produced_date = produce_reddit_data(last_date)
    write = write_metadata(produced_date)

    ensure >> last_date >> produced_date >> write


reddit_producer_dag()
