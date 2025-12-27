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
    s3_client = MinioClient()
    bucket_name = "dem-reddit-stock-pipeline"

    tickers = ["NVDA", "TSLA"]

    @task()
    def start_pipeline() -> None:
        print(f"Reddit-Stock pipeline has started!")

    @task(task_id="ensure_bucket")
    def ensure_bucket():
        s3_client.ensure_bucket(bucket_name)
        print(f"Bucket: {bucket_name}")

    @task_group(group_id="stock_ingestion")
    def stock_ingestion_group():
        stock_metadata_path="raw/stock/metadata/last_ingested.txt"

        @task
        def get_last_stock_date() -> date:
            fallback_days=30

            data = s3_client.get_object(stock_metadata_path)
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
                latest_date = producer.run(tickers=tickers, start_date=start_date)
            return latest_date

        @task
        def put_stock_metadata(latest_date: date):
            s3_client.put_object(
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
                object_path = f"raw/stock/data/ticker={ticker}/date={d}/stock_raw.csv"
                csv_bytes = df_day.to_csv(index=False).encode("utf-8")

                s3_client.put_object(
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

        input_path = "s3a://dem-reddit-stock-pipeline/raw/stock/data/"
        output_path = "s3a://dem-reddit-stock-pipeline/clean/stock/"

        print(f"[Spark] Attempting to read CSV files from path: {input_path}")
        
        df = (
            spark.read
            .option("header", True)
            .option("recursiveFileLookup", "true") 
            .csv(input_path)
        )

        if df.rdd.isEmpty():
            print("[Spark] No raw data found or path is empty — skipping cleaning.")
            return
        
        print(f"[Spark] Successfully read {df.count()} initial records.")


        df_clean = (
            df.dropna(subset=["ticker", "date", "open", "close"])
            .withColumn("date", to_date(col("date")))
            .withColumn("open", col("open").cast(DoubleType()))
            .withColumn("close", col("close").cast(DoubleType()))
            .withColumn("high", col("high").cast(DoubleType()))
            .withColumn("low", col("low").cast(DoubleType()))
            .withColumn("volume", col("volume").cast(IntegerType()))
            .dropDuplicates(["ticker", "date"])
            .orderBy("ticker", "date")
        )

        count = df_clean.count()
        print(f"[Spark] Cleaned {count} records — saving to {output_path}")

        (
            df_clean.write
            .mode("overwrite")
            .partitionBy("ticker", "date")
            .format("parquet")
            .save(output_path)
        )

        print("[Spark] Cleaning and save completed successfully.")
        
    @task()
    def end_pipeline() -> None:
        print(f"Reddit-Stock pipeline finished successfully!")


    start_pipeline() >> \
    ensure_bucket() >> \
    stock_ingestion_group() >> \
    spark_stock_clean_task() >> \
    end_pipeline()
            
        
reddit_stock_dag()
