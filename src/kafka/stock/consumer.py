import os
import pandas as pd
from confluent_kafka.avro import AvroConsumer


class YfStockConsumer:
    def __init__(
        self,
        topic: str | None = None,
        bootstrap_servers: str | None = None,
        schema_registry_url: str | None = None,
        group_id: str = "stock-consumer",
    ):
        self.topic = topic or os.getenv(
            "KAFKA_TOPIC",
            "stock_prices"
        )
        self.bootstrap_servers = bootstrap_servers or os.getenv(
            "KAFKA_BOOTSTRAP",
            "redpanda-0:9092"
        )
        self.schema_registry_url = schema_registry_url or os.getenv(
            "SCHEMA_REGISTRY_URL",
            "http://redpanda-0:8081"
        )
        self.group_id = group_id or os.getenv(
            "STOCK_CONSUMER_GROUP",
            "stock-consumer",
        )

    def consume(
        self,
        poll_timeout: float = 2.0,
        idle_limit: int = 3,
    ) -> pd.DataFrame:
        consumer = AvroConsumer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "schema.registry.url": self.schema_registry_url,
                "group.id": self.group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )

        consumer.subscribe([self.topic])

        records: list[dict] = []
        idle_count = 0

        try:
            while True:
                msg = consumer.poll(poll_timeout)

                if msg is None:
                    idle_count += 1
                    if idle_count >= idle_limit:
                        break
                    continue

                if msg.error():
                    print(f"[StockConsumer] Error: {msg.error()}")
                    continue

                idle_count = 0
                value = msg.value()
                if value:
                    records.append(value)

            if not records:
                print("[StockConsumer] No new records found")
                return pd.DataFrame()

            df = pd.DataFrame(records)
            df["date"] = pd.to_datetime(df["date"])
            df.sort_values("date", inplace=True)

            consumer.commit()

            print(
                f"[StockConsumer] Consumed {len(df)} records "
                f"from topic '{self.topic}' "
                f"up to {df['date'].max().date()}"
            )

            return df
        finally:
            consumer.close()
