import os
import requests

from datetime import date

from reddit_stock.kafka.constants.avro_schemas import STOCK_RECORD_SCHEMA_STR

# Experiment
#
# This class will not be used because eodhd has a limit of 20 calls per day 
# and each stock is fetched separately :cry:
#
# Will not work if we want more than one stock in the pipeline.
# 
# Keeping it here for reference

class EODHDConnector:
    def __init__(
        self,
        base_url: str = os.getenv(
            "CONNECTOR_BASE_URL", 
            "http://kafka-connect:8083/connectors"),
        schema_registry_url: str = os.getenv(
            "SCHEMA_REGISTRY_URL", 
            "http://redpanda-0:8081")):
        self.base_url = base_url
        self.schema_registry_url = schema_registry_url

    def _build_url(self, ticker: str, start_date: date, end_date: date) -> str:
        return (
            f"https://eodhd.com/api/eod/{ticker}"
            f"?from={start_date:%Y-%m-%d}"
            f"&to={end_date:%Y-%m-%d}"
            f"&api_token=${{env:EODHD_API_TOKEN}}&fmt=json"
        )

    def _build_payload(self, ticker: str, start_date: date, end_date: date) -> dict:
        topic = f"stocks_raw_{ticker.lower()}"
        return {
            "config": {
                "connector.class": "com.redpanda.connect.http.HttpSourceConnector",
                "tasks.max": "1",
                "http.api.url": self._build_url(ticker, start_date, end_date),
                "kafka.topic": topic,
                "poll.interval.ms": str(24 * 60 * 60 * 1000),
                "value.converter": "io.confluent.connect.avro.AvroConverter",
                "value.converter.schema.registry.url": self.schema_registry_url,
                "value.converter.schemas.enable": "true",
                "key.converter": "org.apache.kafka.connect.storage.StringConverter",
                "key.converter.schemas.enable": "false",
                "value.schema": STOCK_RECORD_SCHEMA_STR,
            }
        }
    
    def exists(self, ticker: str) -> bool:
        name = f"eodhd-{ticker.lower()}-connector"
        resp = requests.get(f"{self.base_url}/{name}")
        return resp.status_code == 200

    def upsert(self, ticker: str, start_date: date, end_date: date) -> dict:
        name = f"eodhd-{ticker.lower()}-connector"
        payload = self._build_payload(ticker, start_date, end_date)
        resp = requests.put(f"{self.base_url}/{name}/config", json=payload)
        resp.raise_for_status()

        return {
            "name": name,
            "topic": f"stocks_raw_{ticker.lower()}",
            "status_code": resp.status_code,
            "response": resp.json() if resp.text else {}
        }
