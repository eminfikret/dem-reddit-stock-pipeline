import os
import pandas as pd
from confluent_kafka.avro import AvroConsumer
from src.config.settings import KAFKA_BOOTSTRAP, SCHEMA_REGISTRY_URL, STOCK_CONSUMER_GROUP, STOCK_KAFKA_TOPIC


class YfStockConsumer:
    def __init__(
        self,
        topic: str = STOCK_KAFKA_TOPIC,
        bootstrap_servers: str = KAFKA_BOOTSTRAP,
        schema_registry_url: str = SCHEMA_REGISTRY_URL,
        group_id: str = STOCK_CONSUMER_GROUP,
    ):
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        self.schema_registry_url = schema_registry_url
        self.group_id = group_id
        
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
