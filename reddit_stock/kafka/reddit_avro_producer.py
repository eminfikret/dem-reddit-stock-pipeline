import praw
from confluent_kafka.avro import AvroProducer, load, loads
from confluent_kafka.admin import AdminClient, NewTopic
import json
import time
from datetime import date, timedelta, timezone, datetime
import os


class RedditAvroProducer:
    def __init__(
        self,
        topic: str = None,
        schema_path: str = None,
        bootstrap_servers: str = None,
        schema_registry_url: str = None,
    ):
        self.topic = topic or "reddit_posts_raw"
        self.bootstrap_servers = bootstrap_servers or "redpanda-0:9092"
        self.schema_registry_url = schema_registry_url or "http://redpanda-0:8081"

        if schema_path:
            self.schema_path = schema_path
        else:
            base_dir = os.path.dirname(os.path.abspath(__file__))
            self.schema_path = os.path.normpath(os.path.join(base_dir, "schemas", "reddit_record.avsc"))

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
        
        self.reddit = praw.Reddit(
            client_id="AhxiwzxCty1QCwlaM2vNLw",
            client_secret="ChdAW9yW5fWLC0-0-tpSXO16XQX-1w",
            user_agent="nvidia_producer_script/1.0"
        )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            if hasattr(self, "producer"): # prevents error if self.producer was never created
                self.producer.flush()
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

    def run(self, subreddits: dict, keywords: list, start_date=None, end_date=None, fallback_days=30):
        if not subreddits or not isinstance(subreddits, dict):
            raise ValueError("`subreddits` must be a non-empty dict of subreddit lists.")
        if not keywords or not isinstance(keywords, list):
            raise ValueError("`keywords` must be a non-empty list of strings.")
    
        total = 0
        latest_date = None
        today = date.today()
        start_date = start_date or (today - timedelta(days=fallback_days))
        end_date = end_date or today
        print(f"[Producer] Fetching posts {start_date} → {end_date}")

        def post_in_timeframe(submission):
            created = datetime.fromtimestamp(submission.created_utc).date()
            return start_date <= created <= end_date

        def contains_keyword(submission):
            text = f"{submission.title} {submission.selftext or ''}".lower()
            return any(k in text for k in keywords)

        for group, subreddit_list in subreddits.items():
            print(f"\n[Group: {group}] Processing {len(subreddit_list)} subreddits...")
            for subreddit_name in subreddit_list:
                try:
                    subreddit = self.reddit.subreddit(subreddit_name)
                    print(f"Fetching from r/{subreddit_name}...")

                    for submission in subreddit.new(limit=None):
                        if not post_in_timeframe(submission):
                            continue
                        # Only filter by keywords for finance/tech groups
                        if group in ["finance", "tech"] and not contains_keyword(submission):
                            continue

                        record = {
                            "id": submission.id,
                            "subreddit": subreddit_name,
                            "title": submission.title,
                            "selftext": submission.selftext,
                            "created_utc": submission.created_utc,
                            "score": submission.score,
                            "upvote_ratio": submission.upvote_ratio,
                            "num_comments": submission.num_comments,
                            "total_awards_received": submission.total_awards_received,
                            "url": submission.url
                        }
                    
                        self.producer.produce(topic=self.topic, key=submission.id, value=record)
                        total += 1
                        dt = datetime.fromtimestamp(submission.created_utc, tz=timezone.utc)
                        latest_date = dt.date()
                        print(f"Produced: [{subreddit_name}] {submission.title[:80]}")
                        
                except Exception as e:
                    print(f"Skipping r/{subreddit_name}: {e}")
                    continue

        self.producer.flush()
        latest_date = latest_date or start_date
        print(f"[Producer] Published {total} records from {sum(len(v) for v in subreddits.values())} subreddits up to {latest_date}")
        return latest_date