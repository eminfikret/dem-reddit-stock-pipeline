import pandas as pd
from datetime import date, timedelta
from airflow.sdk import task, task_group

from src.storage.minio_client import MinioClient
from src.kafka.reddit.producer import RedditProducer
from src.kafka.reddit.consumer import RedditConsumer
from src.utils.logging import log_dataframe


@task_group(group_id="reddit_ingestion")
def reddit_ingestion_group():
    """
    Reddit ingestion pipeline:
    - ensure bucket
    - read last ingested date
    - produce reddit posts to Kafka
    - consume from Kafka
    - store raw JSONL in MinIO
    """

    BUCKET = "reddit-data-raw"
    METADATA_PATH = "metadata/last_ingested.txt"
    FALLBACK_DAYS = 30

    s3 = MinioClient()

    TICKER_KEYWORDS = {
        "NVDA": [
            "nvidia",
            "nvda"
        ],
        "TSLA": [
            "tesla",
            "tsla"
        ],
    }

    TARGET_SUBREDDITS = {
        "focused": [
            "NvidiaStock",
            "NVDA_Stock",
            "NVIDIA"
        ],
        "finance": [
            "wallstreetbets",
            "WallStreetbetsELITE",
            "stocks",
            "StocksAndTrading",
            "options",
            "investing",
            "portfolios",
            "ValueInvesting"
        ],
        "tech": [
            "technology",
            "technews",
            "hardware",
            "MachineLearning",
            "ArtificialInteligence"
        ]
    }

    @task
    def ensure_bucket():
        s3.ensure_bucket(BUCKET)
        print(f"[RedditIngestion] Bucket ensured: {BUCKET}")

    @task
    def get_last_ingested_date() -> date:
        data = s3.get_object(BUCKET, METADATA_PATH)

        if not data:
            fallback = date.today() - timedelta(days=FALLBACK_DAYS)
            print(
                "[RedditIngestion] No metadata found. "
                f"Using fallback: {fallback}"
            )
            return fallback

        try:
            value = date.fromisoformat(data.decode().strip())
            print(f"[RedditIngestion] Last ingested date: {value}")
            return value
        except Exception:
            fallback = date.today() - timedelta(days=FALLBACK_DAYS)
            print(
                "[RedditIngestion] Invalid metadata. "
                f"Using fallback: {fallback}"
            )
            return fallback

    @task
    def run_reddit_producer(start_date: date) -> date:
        producer = RedditProducer()

        latest_date = producer.produce(
            subreddits=TARGET_SUBREDDITS,
            ticker_keywords=TICKER_KEYWORDS,
            start_date=start_date,
        )

        print(
            "[RedditIngestion] Producer finished. "
            f"Latest date: {latest_date}"
        )
        return latest_date

    @task
    def write_metadata(latest_date: date):
        s3.put_object(
            BUCKET,
            METADATA_PATH,
            latest_date.strftime("%Y-%m-%d").encode(),
            content_type="text/plain",
        )
        print(f"[RedditIngestion] Metadata updated to {latest_date}")

    @task
    def consume_and_store_reddit():
        consumer = RedditConsumer()
        df = consumer.consume()

        if df is None or df.empty:
            print("[RedditIngestion] No data consumed")
            return

        df["created_utc"] = pd.to_datetime(df["created_utc"], utc=True)

        log_dataframe(df, name="RedditRaw")

        df = df.explode("tickers").dropna(subset=["tickers"])

        for (ticker, d), group in df.groupby(
            ["tickers", df["created_utc"].dt.date]
        ):
            path = f"data/ticker={ticker}/date={d}/reddit_raw.jsonl"

            s3.put_object(
                BUCKET,
                path,
                group.to_json(
                    orient="records",
                    lines=True,
                    date_format="iso",
                ).encode(),
                content_type="application/json",
            )

            print(
                "[RedditIngestion] Stored file | "
                f"ticker={ticker}, date={d}, rows={len(group)}"
            )

    ensure = ensure_bucket()
    last_date = get_last_ingested_date()
    produced_date = run_reddit_producer(last_date)
    consume = consume_and_store_reddit()
    write = write_metadata(produced_date)

    ensure >> last_date
    last_date >> produced_date
    produced_date >> consume
    consume >> write
