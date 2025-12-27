import pandas as pd

from datetime import date, datetime, timedelta

from airflow.sdk import dag, task, task_group

from pyspark import SparkContext
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, IntegerType
from pyspark.sql.functions import col, to_date

from reddit_stock.s3.minio.minio_client import MinioClient 

from reddit_stock.kafka.stock_avro_consumer import StockAvroConsumer
from reddit_stock.kafka.stock_avro_producer import StockAvroProducer

from reddit_stock.kafka.reddit_avro_producer import RedditAvroProducer
from reddit_stock.kafka.reddit_avro_consumer import RedditAvroConsumer


@dag(
    dag_id="reddit_stock",
    description="Reddit stock pipeline",
    default_args={"owner": "group_7"},
    tags=["dem", "reddit", "stock"],
    start_date=datetime(2025, 1, 1),
    schedule="0 9 * * *",
    end_date=datetime(2026, 1, 1),
    catchup=False,
)
def reddit_stock_dag():
    stock_bucket_name = "stock-data-raw"
    reddit_bucket_name = "reddit-data-raw"
    buckets = [stock_bucket_name, reddit_bucket_name]
    s3_client = MinioClient(buckets=buckets)

    ticker_keywords = {
        "NVDA": ["nvidia", "nvda"],
        "TSLA": ["tesla", "tsla"],
    }

    target_subreddits = {
        "focused": ["NvidiaStock", "NVDA_Stock", "NVIDIA"],
        "finance": ["wallstreetbets", "WallStreetbetsELITE", "stocks", "StocksAndTrading", "options", "investing", "portfolios", "ValueInvesting"],
        "tech": ["technology", "technews", "hardware", "MachineLearning", "ArtificialInteligence"]
    }

    @task()
    def start_pipeline() -> None:
        print(f"Reddit-Stock pipeline has started!")

    @task(task_id="ensure_stock_raw_bucket")
    def ensure_stock_raw_bucket():
        s3_client.ensure_bucket(stock_bucket_name)
        print(f"Stock bucket created with name: {stock_bucket_name}")

    @task(task_id="ensure_reddit_raw_bucket")
    def ensure_reddit_raw_bucket():
        s3_client.ensure_bucket(reddit_bucket_name)
        print(f"Reddit bucket created with name: {reddit_bucket_name}")

    @task_group(group_id="stock_ingestion")
    def stock_ingestion_group():
        stock_metadata_path="/metadata/last_ingested.txt"

        @task
        def get_last_stock_date() -> date:
            fallback_days=30

            data = s3_client.get_object(stock_bucket_name, stock_metadata_path)
            if not data:
                fallback = date.today() - timedelta(days=fallback_days)
                print(f"No metadata file found. Using fallback start date: {fallback}")
                return fallback
            try:
                content = data.decode("utf-8").strip()
                return date.fromisoformat(content)
            except Exception as e:
                print(f"Could not parse metadata ({e}). Using fallback.")
                return date.today() - timedelta(days=fallback_days)

        @task
        def run_stock_producer(start_date: date) -> date:
            with StockAvroProducer() as producer:
                latest_date = producer.run(
                    tickers=list(ticker_keywords.keys()),
                    start_date=start_date,
                )
            return latest_date

        @task
        def put_stock_metadata(latest_date: date):
            s3_client.put_object(
                stock_bucket_name,
                stock_metadata_path,
                latest_date.strftime("%Y-%m-%d").encode("utf-8"),
                content_type="text/plain",
            )
            print(f"Updated last ingested date to {latest_date}")

        @task
        def run_consume_stock_avro() -> pd.DataFrame:
            with StockAvroConsumer() as consumer:
                df = consumer.consume()
            return df
        
        @task
        def save_stock_raw_to_minio(df: pd.DataFrame):
            if df is None or df.empty:
                print("No data to save.")
                return

            df["date"] = pd.to_datetime(df["date"])

            for (ticker, d), df_day in df.groupby(["ticker", df["date"].dt.date]):
                object_path = f"data/ticker={ticker}/date={d}/stock_raw.csv"
                csv_bytes = df_day.to_csv(index=False).encode("utf-8")

                s3_client.put_object(
                    stock_bucket_name,
                    object_path,
                    csv_bytes,
                )
                print(f"[{ticker}] Saved {len(df_day)} rows to {object_path}")


        last_stock_date = get_last_stock_date()
        updated_stock_date = run_stock_producer(last_stock_date)
        stock_df = run_consume_stock_avro()

        last_stock_date >> \
        updated_stock_date >> \
        put_stock_metadata(updated_stock_date) >> \
        stock_df >> \
        save_stock_raw_to_minio(stock_df)
    
    @task.pyspark(config_kwargs={
        "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
        "spark.hadoop.fs.s3a.access.key": "minioadmin",
        "spark.hadoop.fs.s3a.secret.key": "minioadmin",
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.jars.packages": "org.apache.hadoop:hadoop-aws:3.4.0,com.amazonaws:aws-java-sdk-bundle:1.12.772",
    })
    def spark_stock_clean_task(spark: SparkSession, sc: SparkContext) -> None:
        print("[Spark] Starting stock data cleaning and save pipeline (local mode)")

    @task_group(group_id="reddit_ingestion")
    def reddit_ingestion_group():
        reddit_metadata_path="/metadata/last_ingested.txt"

        @task
        def get_last_reddit_date() -> date:
            fallback_days = 30

            data = s3_client.get_object(reddit_bucket_name, reddit_metadata_path)
            if not data:
                fallback = date.today() - timedelta(days=fallback_days + 1)
                print(f"No Reddit metadata found. Using fallback start date: {fallback}")
                return fallback

            try:
                content = data.decode("utf-8").strip()
                return date.fromisoformat(content)
            except Exception as e:
                print(f"Could not parse Reddit metadata ({e}). Using fallback.")
                return fallback

        @task
        def run_reddit_producer(start_date: date) -> date:
            with RedditAvroProducer() as producer:
                latest_date = producer.run(
                    subreddits=target_subreddits,
                    ticker_keywords=ticker_keywords,
                    start_date=start_date,
                )
            return latest_date

        @task
        def put_reddit_metadata(latest_date: date):
            s3_client.put_object(
                reddit_bucket_name,
                reddit_metadata_path,
                latest_date.isoformat().encode("utf-8"),
                content_type="text/plain",
            )
            print(f"Updated Reddit last ingested date to {latest_date}")


        @task
        def run_consume_reddit_avro() -> pd.DataFrame:
            with RedditAvroConsumer() as consumer:
                df = consumer.consume()
                print(df.head())
            return df

        @task
        def save_reddit_raw_to_minio(df: pd.DataFrame):
            if df is None or df.empty:
                print("No data to save.")
                return
            
            df_exploded = df.explode("tickers")
            df_exploded = df_exploded.dropna(subset=["tickers"])
            df_exploded["created_utc"] = pd.to_datetime(df_exploded["created_utc"], utc=True)

            for (ticker, d), group_df in df_exploded.groupby(
                ["tickers", df_exploded["created_utc"].dt.date]
            ):
                object_path = f"data/ticker={ticker}/date={d}/reddit_raw.csv"

                csv_bytes = group_df.to_csv(index=False).encode("utf-8")

                s3_client.put_object(
                    reddit_bucket_name,
                    object_path,
                    csv_bytes,
                    content_type="text/csv",
                )

                print(f"[Reddit] Saved {len(group_df)} rows to {object_path}")

        last_reddit_date = get_last_reddit_date()
        updated_reddit_date = run_reddit_producer(last_reddit_date)
        reddit_df = run_consume_reddit_avro()

        last_reddit_date >> \
        updated_reddit_date >> \
        put_reddit_metadata(updated_reddit_date) >> \
        reddit_df >> \
        save_reddit_raw_to_minio(reddit_df)

    @task()
    def end_pipeline() -> None:
        print(f"Reddit-Stock pipeline finished successfully!")


    start = start_pipeline()
    stock_bucket = ensure_stock_raw_bucket()
    reddit_bucket = ensure_reddit_raw_bucket()
    stock_group = stock_ingestion_group()
    reddit_group = reddit_ingestion_group()
    end = end_pipeline()

    # Run both ingestion processes in parallel
    start >> [stock_bucket, reddit_bucket]
    stock_bucket >> stock_group
    reddit_bucket >> reddit_group
    [stock_group, reddit_group] >> end

reddit_stock_dag()
