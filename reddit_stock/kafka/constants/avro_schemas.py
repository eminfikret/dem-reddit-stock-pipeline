import json
from pathlib import Path

SCHEMA_PATH = Path("config/kafka-connect/connect-plugins/schemas/stock_record.avsc")

if not SCHEMA_PATH.exists():
    raise FileNotFoundError(f"Avro schema not found at {SCHEMA_PATH}")

with SCHEMA_PATH.open("r") as f:
    STOCK_RECORD_SCHEMA = json.load(f)

STOCK_RECORD_SCHEMA_STR = json.dumps(STOCK_RECORD_SCHEMA)
