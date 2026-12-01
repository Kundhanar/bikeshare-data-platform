"""Central configuration, read from environment variables with local defaults."""
import os
from pathlib import Path

WAREHOUSE = {
    "host": os.getenv("WAREHOUSE_HOST", "localhost"),
    "port": int(os.getenv("WAREHOUSE_PORT", "5433")),
    "dbname": os.getenv("WAREHOUSE_DB", "bikeshare"),
    "user": os.getenv("WAREHOUSE_USER", "bikeshare"),
    "password": os.getenv("WAREHOUSE_PASSWORD", "bikeshare"),
}

DATA_DIR = Path(os.getenv("DATA_DIR", Path(__file__).resolve().parent.parent / "data"))

TRIPDATA_BASE_URL = os.getenv("TRIPDATA_BASE_URL", "https://s3.amazonaws.com/tripdata")
GBFS_BASE_URL = os.getenv("GBFS_BASE_URL", "https://gbfs.citibikenyc.com/gbfs/en")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
TOPIC_STATION_STATUS = os.getenv("TOPIC_STATION_STATUS", "station_status")
TOPIC_STATION_STATUS_DLQ = os.getenv("TOPIC_STATION_STATUS_DLQ", "station_status_dlq")

# Streaming window settings
WINDOW_MINUTES = int(os.getenv("WINDOW_MINUTES", "5"))
ALLOWED_LATENESS_MINUTES = int(os.getenv("ALLOWED_LATENESS_MINUTES", "2"))
