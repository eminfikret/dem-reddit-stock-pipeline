import os
from datetime import date, timedelta, timezone, datetime
from typing import Dict, List

import praw
from confluent_kafka.avro import AvroProducer, load, loads


class RedditProducer:
    def __init__(
        self,
        topic: str | None = None,
        schema_path: str | None = None,
        bootstrap_servers: str | None = None,
        schema_registry_url: str | None = None,
    ):
        self.topic = topic or os.getenv(
            "REDDIT_KAFKA_TOPIC",
            "reddit_posts_raw"
        )
        self.bootstrap_servers = bootstrap_servers or os.getenv(
            "KAFKA_BOOTSTRAP", "redpanda-0:9092"
        )
        self.schema_registry_url = schema_registry_url or os.getenv(
            "SCHEMA_REGISTRY_URL", "http://redpanda-0:8081"
        )

        base_dir = os.path.dirname(os.path.abspath(__file__))
        self.schema_path = schema_path or os.path.join(
            base_dir, "schemas", "reddit_record.avsc"
        )

        self.producer = AvroProducer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "schema.registry.url": self.schema_registry_url,
            },
            default_key_schema=loads('{"type": "string"}'),
            default_value_schema=load(self.schema_path),
        )

        self.reddit = praw.Reddit(
            client_id=os.getenv("REDDIT_CLIENT_ID"),
            client_secret=os.getenv("REDDIT_CLIENT_SECRET"),
            user_agent=os.getenv(
                "REDDIT_USER_AGENT",
                "dem-reddit-producer/1.0",
            ),
        )

    def produce(
        self,
        subreddits: Dict[str, List[str]],
        ticker_keywords: Dict[str, List[str]],
        start_date: date,
        fallback_days: int = 30,
    ) -> date:
        if not subreddits:
            raise ValueError("subreddits must not be empty")

        if not ticker_keywords:
            raise ValueError("ticker_keywords must not be empty")

        end_date = date.today() - timedelta(days=1)
        start_date = start_date or (end_date - timedelta(days=fallback_days))

        print(f"[RedditProducer] Fetching posts from {start_date} to {end_date}")

        total = 0
        latest_datetime: datetime | None = None

        def is_in_window(ts: float) -> bool:
            d = datetime.fromtimestamp(ts, tz=timezone.utc).date()
            return start_date < d <= end_date

        def detect_tickers(text: str) -> List[str]:
            text = (text or "").lower()
            return [
                ticker
                for ticker, keywords in ticker_keywords.items()
                if any(k in text for k in keywords)
            ]

        for group, subreddit_names in subreddits.items():
            print(f"[RedditProducer] Group '{group}' with {len(subreddit_names)} subreddits")

            for subreddit_name in subreddit_names:
                try:
                    subreddit = self.reddit.subreddit(subreddit_name)

                    for submission in subreddit.new(limit=None):
                        if not is_in_window(submission.created_utc):
                            continue

                        text = f"{submission.title} {submission.selftext or ''}"
                        tickers = detect_tickers(text)

                        if not tickers:
                            continue

                        record = {
                            "id": submission.id,
                            "subreddit": subreddit_name,
                            "title": submission.title,
                            "selftext": submission.selftext,
                            "created_utc": submission.created_utc,
                            "tickers": tickers,
                            "score": submission.score,
                            "upvote_ratio": submission.upvote_ratio,
                            "num_comments": submission.num_comments,
                            "total_awards_received": submission.total_awards_received,
                            "url": submission.url,
                        }

                        self.producer.produce(
                            topic=self.topic,
                            key=submission.id,
                            value=record,
                        )

                        total += 1
                        dt = datetime.fromtimestamp(
                            submission.created_utc, tz=timezone.utc
                        )
                        latest_datetime = (
                            dt if not latest_datetime else max(latest_datetime, dt)
                        )

                except Exception as e:
                    print(f"[RedditProducer] Skipping r/{subreddit_name}: {e}")

        self.producer.flush()

        latest_date = (
            latest_datetime.date() if latest_datetime else start_date
        )

        print(
            f"[RedditProducer] Published {total} records "
            f"up to {latest_date}"
        )

        return latest_date
