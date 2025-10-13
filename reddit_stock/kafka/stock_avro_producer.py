import os
import yfinance as yf
from datetime import date, timedelta
from confluent_kafka.avro import AvroProducer, load, loads
from confluent_kafka.admin import AdminClient, NewTopic


class StockAvroProducer:
    def __init__(
        self,
        topic: str = None,
        schema_path: str = None,
        bootstrap_servers: str = None,
        schema_registry_url: str = None,
    ):
        self.topic = topic or os.getenv("KAFKA_TOPIC", "stock_prices")
        self.bootstrap_servers = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP", "redpanda-0:9092")
        self.schema_registry_url = schema_registry_url or os.getenv("SCHEMA_REGISTRY_URL", "http://redpanda-0:8081")

        if schema_path:
            self.schema_path = schema_path
        else:
            base_dir = os.path.dirname(os.path.abspath(__file__))
            self.schema_path = os.path.normpath(os.path.join(base_dir, "schemas", "stock_record.avsc"))

        self.admin = AdminClient({"bootstrap.servers": self.bootstrap_servers})
        self._ensure_topic()

        self.key_schema = loads('{"type": "string"}')
        self.value_schema = load(self.schema_path)
        self.producer = AvroProducer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "schema.registry.url": self.schema_registry_url,
            },
            default_key_schema=self.key_schema,
            default_value_schema=self.value_schema,
        )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            if hasattr(self, "producer"):
                self.producer.flush()
                self.producer.close()
        except Exception as e:
            print(f"Warning: failed to close producer cleanly: {e}")

    def _ensure_topic(self):
        topics = self.admin.list_topics(timeout=5).topics.keys()
        if self.topic not in topics:
            fs = self.admin.create_topics([NewTopic(self.topic, num_partitions=1, replication_factor=1)])
            for _, f in fs.items():
                try:
                    f.result()
                    print(f"Created topic: {self.topic}")
                except Exception as e:
                    print(f"Failed to create topic {self.topic}: {e}")
        else:
            print(f"Topic exists: {self.topic}")

    def run(self, symbol="NVDA", start_date=None, end_date=None, fallback_days=30):
        today = date.today()
        start_date = start_date or (today - timedelta(days=fallback_days))
        end_date = end_date or today

        df = yf.download(
            symbol,
            start=start_date + timedelta(days=1),
            end=end_date + timedelta(days=1),
            interval="1d",
            progress=False,
        )

        if df.empty:
            print("No new rows fetched.")
            return start_date

        count = 0
        for ts, row in df.iterrows():
            record = {
                "symbol": symbol,
                "date": ts.strftime("%Y-%m-%d"),
                "open": float(row["Open"]),
                "close": float(row["Close"]),
                "high": float(row["High"]),
                "low": float(row["Low"]),
                "volume": int(row["Volume"]),
            }
            self.producer.produce(topic=self.topic, key=symbol, value=record)
            count += 1

        self.producer.flush()
        latest_date = df.index.max().date()

        try:
            self.producer.close()
        except Exception as e:
            print(f"Warning: failed to close producer cleanly: {e}")

        print(f"Published {count} records for {symbol} ({start_date} → {latest_date}) to topic '{self.topic}'.")
        return latest_date
