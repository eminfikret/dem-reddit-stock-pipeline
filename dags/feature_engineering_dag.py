from datetime import datetime

from airflow.sdk import dag, task
from pyspark.sql import SparkSession

from src.config.settings import (
    FEATURES_BUCKET,
    FEATURES_PREFIX,
    RAW_DATA_PREFIX,
    REDDIT_BUCKET,
    SPARK_S3_CONFIG,
    STOCK_BUCKET
)
from src.storage.minio_client import MinioClient


@dag(
    dag_id="feature_engineering",
    description="Build daily Reddit + Stock features using Spark",
    tags=["spark", "features", "minio", "preprocessing"],
    start_date=datetime(2025, 1, 1),
    schedule="0 8 * * *",
    catchup=False,
)
def feature_engineering_dag():
    s3_client = MinioClient()

    @task
    def ensure_bucket():
        s3_client.ensure_bucket(FEATURES_BUCKET)
        print(f"[Features] Bucket ensured: {FEATURES_BUCKET}")

    @task.pyspark(config_kwargs=SPARK_S3_CONFIG)
    def build_features(spark: SparkSession):
        from pyspark.sql import functions as F
        from pyspark.sql.types import FloatType
        from textblob import TextBlob

        print("[Features] Reading raw Reddit data")
        reddit_df = spark.read.json(
            f"s3a://{REDDIT_BUCKET}/{RAW_DATA_PREFIX}/"
        )

        print("[Features] Reading raw stock data")
        stock_df = spark.read.csv(
            f"s3a://{STOCK_BUCKET}/{RAW_DATA_PREFIX}/",
            header=True,
            inferSchema=True,
        )

        reddit_df = reddit_df.withColumn(
            "text",
            F.concat_ws(" ", F.col("title"), F.col("selftext")),
        )

        reddit_df = reddit_df.withColumn(
            "post_date",
            F.to_date(F.to_timestamp("created_utc")),
        )

        reddit_df = reddit_df.withColumn(
            "ticker",
            F.coalesce(F.col("ticker"), F.col("tickers")),
        ).drop("tickers")

        reddit_df = reddit_df.dropna(subset=["ticker", "post_date"])

        def sentiment(text: str) -> float:
            if not text or not text.strip():
                return 0.0
            return float(TextBlob(text).sentiment.polarity)

        sentiment_udf = F.udf(sentiment, FloatType())

        reddit_df = reddit_df.withColumn(
            "sentiment_score",
            sentiment_udf(F.col("text")),
        )

        reddit_daily = (
            reddit_df
            .groupBy("ticker", "post_date")
            .agg(
                F.count("*").alias("num_posts"),
                F.avg("score").alias("avg_score"),
                F.avg("num_comments").alias("avg_num_comments"),
                F.avg("sentiment_score").alias("avg_sentiment"),
            )
        )

        stock_df = stock_df.withColumn(
            "date",
            F.to_date("date"),
        )

        stock_df = (
            stock_df
            .dropna(subset=["ticker", "date"])
            .dropDuplicates(["ticker", "date"])
        )

        features_df = (
            stock_df
            .join(
                reddit_daily,
                (stock_df.ticker == reddit_daily.ticker)
                & (stock_df.date == reddit_daily.post_date),
                how="left",
            )
            .drop(reddit_daily.ticker)
            .drop("post_date")
            .fillna({
                "num_posts": 0,
                "avg_score": 0,
                "avg_num_comments": 0,
                "avg_sentiment": 0.0,
            })
        )
        
        features_df = features_df.dropDuplicates(["ticker", "date"])

        print("[Features] Writing features to MinIO")
        features_df.show()

        features_df.write \
            .mode("overwrite") \
            .parquet(
                f"s3a://{FEATURES_BUCKET}/{FEATURES_PREFIX}"
            )

        print("[Features] Feature engineering completed successfully")

    ensure_bucket() >> build_features()


feature_engineering_dag()
