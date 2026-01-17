import pandas as pd
from confluent_kafka.avro import AvroConsumer
from datetime import datetime, timezone

from src.config.settings import (
    KAFKA_BOOTSTRAP,
    SCHEMA_REGISTRY_URL,
    REDDIT_KAFKA_TOPIC,
    REDDIT_CONSUMER_GROUP,
)


class RedditConsumer:
    def __init__(
        self,
        topic: str = REDDIT_KAFKA_TOPIC,
        bootstrap_servers: str = KAFKA_BOOTSTRAP,
        schema_registry_url: str = SCHEMA_REGISTRY_URL,
        group_id: str = REDDIT_CONSUMER_GROUP,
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
                    print(f"[RedditConsumer] Error: {msg.error()}")
                    continue

                idle_count = 0
                value = msg.value()
                if value:
                    value["created_utc"] = datetime.fromtimestamp(
                        value["created_utc"],
                        tz=timezone.utc,
                    )
                    records.append(value)

            if not records:
                print("[RedditConsumer] No new records found")
                return pd.DataFrame()

            df = pd.DataFrame(records)
            df.drop_duplicates(subset=["id"], inplace=True)
            df["created_utc"] = pd.to_datetime(df["created_utc"], utc=True)
            df.sort_values("created_utc", inplace=True)

            consumer.commit()

            print(
                f"[RedditConsumer] Consumed {len(df)} records "
                f"from topic '{self.topic}'"
            )

            return df
        finally:
            consumer.close()
