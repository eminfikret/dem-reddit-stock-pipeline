import os
from datetime import date
import yfinance as yf
from confluent_kafka.avro import AvroProducer, load, loads


class YfStockProducer:
    def __init__(
        self,
        topic: str | None = None,
        schema_path: str | None = None,
        bootstrap_servers: str | None = None,
        schema_registry_url: str | None = None,
    ):
        self.topic = topic or os.getenv(
            "KAFKA_TOPIC",
            "stock_prices",
        )
        self.bootstrap_servers = bootstrap_servers or os.getenv(
            "KAFKA_BOOTSTRAP",
            "redpanda-0:9092",
        )
        self.schema_registry_url = schema_registry_url or os.getenv(
            "SCHEMA_REGISTRY_URL",
            "http://redpanda-0:8081",
        )

        base_dir = os.path.dirname(os.path.abspath(__file__))
        self.schema_path = schema_path or os.path.join(
            base_dir,
            "schemas",
            "yfinance_stock_record.avsc",
        )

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

    def produce(
        self,
        tickers: list[str],
        start_date: date,
        end_date: date,
    ) -> date:
        if not tickers:
            raise ValueError("tickers must be a non-empty list")

        print(f"[StockProducer] Fetching {tickers} | {start_date} → {end_date}")

        data = yf.download(
            tickers,
            start=start_date,
            end=end_date,
            interval="1d",
            auto_adjust=True,
            progress=False,
        )

        if data is None or data.empty:
            print("[StockProducer] No new data fetched")
            return start_date

        data.columns = [f"{lvl1}_{lvl0}" for lvl0, lvl1 in data.columns]
        data.reset_index(inplace=True)

        total = 0
        latest_date = start_date

        for _, row in data.iterrows():
            day = row["Date"].date()

            for ticker in tickers:
                try:
                    record = {
                        "ticker": ticker,
                        "date": day.strftime("%Y-%m-%d"),
                        "open": float(row[f"{ticker}_Open"]),
                        "close": float(row[f"{ticker}_Close"]),
                        "high": float(row[f"{ticker}_High"]),
                        "low": float(row[f"{ticker}_Low"]),
                        "volume": int(row[f"{ticker}_Volume"]),
                    }

                    self.producer.produce(
                        topic=self.topic,
                        key=ticker,
                        value=record,
                    )

                    total += 1
                    latest_date = day

                except KeyError:
                    continue

        self.producer.flush()

        print(
            f"[StockProducer] Published {total} records "
            f"for {len(tickers)} ticker(s) up to {latest_date}"
        )

        return latest_date
