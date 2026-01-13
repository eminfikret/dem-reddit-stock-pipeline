from airflow.sdk import task, task_group
from pyspark.sql import SparkSession

from src.storage.minio_client import MinioClient
from src.utils.logging import log_dataframe


@task_group(group_id="feature_engineering")
def feature_engineering_group():
    """
    Feature engineering pipeline:
    - ensure features bucket
    - read raw Reddit + stock data
    - compute daily aggregated features
    - write parquet features to MinIO
    """

    FEATURES_BUCKET = "reddit-stock-features"
    FEATURES_PATH = "features/"

    s3 = MinioClient()

    @task
    def ensure_bucket():
        s3.ensure_bucket(FEATURES_BUCKET)
        print(f"[Features] Bucket ensured: {FEATURES_BUCKET}")

    @task.pyspark(
        config_kwargs={
            "spark.hadoop.fs.s3a.endpoint": "http://minio:9000",
            "spark.hadoop.fs.s3a.access.key": "minioadmin",
            "spark.hadoop.fs.s3a.secret.key": "minioadmin",
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
            "spark.jars.packages": (
                "org.apache.hadoop:hadoop-aws:3.4.0,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.772"
            ),
            "spark.sql.shuffle.partitions": "8",
            "spark.default.parallelism": "8",
        }
    )
    def build_features(spark: SparkSession):
        from pyspark.sql import functions as F
        from pyspark.sql.types import FloatType
        from textblob import TextBlob

        print("[Features] Reading raw Reddit data")
        reddit_df = spark.read.json(
            "s3a://reddit-data-raw/data/"
        )

        print("[Features] Reading raw stock data")
        stock_df = spark.read.csv(
            "s3a://stock-data-raw/data/",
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

        stock_df = stock_df.dropna(subset=["ticker", "date"])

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

        log_dataframe(features_df, name="RedditStockFeatures")
        print("[Features] Writing features to MinIO")

        features_df.write \
            .mode("overwrite") \
            .parquet(
                f"s3a://{FEATURES_BUCKET}/{FEATURES_PATH}"
            )

        print("[Features] Feature engineering completed successfully")

    ensure_bucket() >> build_features()
