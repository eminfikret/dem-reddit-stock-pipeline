import os

# Buckets & Paths
REDDIT_BUCKET = "reddit-data-raw"
STOCK_BUCKET = "stock-data-raw"
FEATURES_BUCKET = "reddit-stock-features"
ARTIFACTS_BUCKET = "mlflow-artifacts"

RAW_DATA_PREFIX = "data/"
FEATURES_PREFIX = "features/"
METADATA_PREFIX = "metadata/"

# Business Logic
FALLBACK_DAYS = 30
METADATA_PATH = "metadata/last_ingested.txt"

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
STOCK_TICKERS = list(TICKER_KEYWORDS.keys())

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

# Reddit credentials
REDDIT_CLIENT_ID = os.getenv("REDDIT_CLIENT_ID")
REDDIT_CLIENT_SECRET = os.getenv("REDDIT_CLIENT_SECRET")
REDDIT_USER_AGENT = os.getenv("REDDIT_USER_AGENT")

# Kafka
KAFKA_BOOTSTRAP = os.getenv(
    "KAFKA_BOOTSTRAP",
    "redpanda-0:9092",
)

SCHEMA_REGISTRY_URL = os.getenv(
    "SCHEMA_REGISTRY_URL",
    "http://redpanda-0:8081",
)

REDDIT_KAFKA_TOPIC = "reddit_posts"
STOCK_KAFKA_TOPIC = "stock_prices"

REDDIT_CONSUMER_GROUP = "reddit-consumer"
STOCK_CONSUMER_GROUP = "stock-consumer"

# MinIO / S3
MINIO_ENDPOINT = os.getenv(
    "MINIO_ENDPOINT",
    "minio:9000"
)
MLFLOW_S3_ENDPOINT_URL = f"http://{MINIO_ENDPOINT}"
MINIO_ACCESS_KEY = os.getenv(
    "MINIO_ACCESS_KEY",
    "minioadmin"
)
MINIO_SECRET_KEY = os.getenv(
    "MINIO_SECRET_KEY",
    "minioadmin"
)
MINIO_SECURE = os.getenv(
    "MINIO_SECURE",
    "false"
).lower() == "true"

# Spark
SPARK_S3_CONFIG = {
    "spark.hadoop.fs.s3a.endpoint": MINIO_ENDPOINT,
    "spark.hadoop.fs.s3a.access.key": MINIO_ACCESS_KEY,
    "spark.hadoop.fs.s3a.secret.key": MINIO_SECRET_KEY,
    "spark.hadoop.fs.s3a.path.style.access": "true",
    "spark.hadoop.fs.s3a.connection.ssl.enabled": str(MINIO_SECURE).lower(),
    "spark.jars.packages": (
        "org.apache.hadoop:hadoop-aws:3.4.0,"
        "com.amazonaws:aws-java-sdk-bundle:1.12.772"
    ),
    "spark.sql.shuffle.partitions": "8",
    "spark.default.parallelism": "8",
}

# MLflow
MLFLOW_TRACKING_URI = os.getenv(
    "MLFLOW_TRACKING_URI",
    "http://mlflow:5000",
)
