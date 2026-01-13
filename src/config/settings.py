from datetime import timedelta

# Buckets
STOCK_BUCKET = "stock-data-raw"

# Metadata
STOCK_METADATA_PATH = "metadata/last_ingested.txt"
FALLBACK_DAYS = 30

# Kafka
STOCK_TICKERS = {
    "NVDA": ["nvidia", "nvda"],
    "TSLA": ["tesla", "tsla"],
}
