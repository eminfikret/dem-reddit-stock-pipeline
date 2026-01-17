
from confluent_kafka.admin import AdminClient, NewTopic

BROKERS = "redpanda-0:9092"

TOPICS = [
    {
        "name": "stock_prices",
        "num_partitions": 1,
        "replication_factor": 1,
    },
    {
        "name": "reddit_posts",
        "num_partitions": 1,
        "replication_factor": 1,
    },
]

def create_topics():
    admin = AdminClient(
        {
            "bootstrap.servers": BROKERS,
        }
    )

    new_topics = [
        NewTopic(
            topic["name"],
            num_partitions=topic["num_partitions"],
            replication_factor=topic["replication_factor"],
        )
        for topic in TOPICS
    ]

    futures = admin.create_topics(new_topics)

    for topic_name, future in futures.items():
        try:
            future.result()
            print(f"[Kafka] Created topic: {topic_name}")
        except Exception as e:
            print(f"[Kafka] Topic '{topic_name}' already exists or skipped: {e}")

if __name__ == "__main__":
    create_topics()
