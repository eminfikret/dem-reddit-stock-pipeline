import os
import pandas as pd
from confluent_kafka.avro import AvroConsumer


class StockAvroConsumer:
    def __init__(
        self,
        topic: str = None,
        bootstrap_servers: str = None,
        schema_registry_url: str = None,
        group_id: str = "stock-consumer",
    ):
        self.topic = topic or os.getenv("KAFKA_TOPIC", "stock_prices")
        self.bootstrap_servers = bootstrap_servers or os.getenv("KAFKA_BOOTSTRAP", "redpanda-0:9092")
        self.schema_registry_url = schema_registry_url or os.getenv("SCHEMA_REGISTRY_URL", "http://redpanda-0:8081")
        self.group_id = group_id

        self.consumer = AvroConsumer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "schema.registry.url": self.schema_registry_url,
                "group.id": self.group_id,
                "auto.offset.reset": "earliest",
            }
        )
        self.consumer.subscribe([self.topic])

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            if hasattr(self, "consumer"):
                self.consumer.close()
                print("Avro consumer closed cleanly.")
        except Exception as e:
            print(f"Warning: failed to close consumer cleanly: {e}")

    def consume(self, timeout=2, idle_limit=3) -> pd.DataFrame:
        idle_count = 0
        records = []

        while True:
            msg = self.consumer.poll(timeout)
            if msg is None:
                idle_count += 1
                if idle_count >= idle_limit:
                    break
                continue

            if msg.error():
                print(f"Consumer error: {msg.error()}")
                continue

            idle_count = 0
            value = msg.value()
            if value:
                records.append(value)

        if not records:
            print("No new records found.")
            return pd.DataFrame()

        df = pd.DataFrame(records)
        df.drop_duplicates(subset=["ticker", "date"], inplace=True)
        df["date"] = pd.to_datetime(df["date"])
        df.sort_values("date", inplace=True)

        print(f"Consumed {len(df)} records from topic '{self.topic}' up to {df['date'].max().date()}.")
        return df
