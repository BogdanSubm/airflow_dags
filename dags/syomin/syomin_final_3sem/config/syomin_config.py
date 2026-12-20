# =====================================================================
# Задание 1. CityBikes -> PostgreSQL (raw-слой)
# =====================================================================
from pathlib import Path

NETWORKS_TABLE = "syomin_networks"
STATIONS_TABLE = "syomin_stations"

NETWORKS_COLUMNS = {
    "id": "text PRIMARY KEY",
    "name": "text",
    "location": "jsonb",
    "href": "text",
    "company": "jsonb",
    "gbfs_href": "text",
    "system": "text",
    "source": "text",
    "ebikes": "boolean",
    "license": "jsonb",
    "instances": "jsonb",
    "scooters": "boolean",
    "payload": "jsonb NOT NULL",
}

STATIONS_COLUMNS = {
    "network_id": f"text NOT NULL REFERENCES {NETWORKS_TABLE}(id)",
    "station_id": "text NOT NULL",
    "name": "text",
    "latitude": "double precision",
    "longitude": "double precision",
    "timestamp": "text",
    "free_bikes": "integer",
    "empty_slots": "integer",
    "extra": "jsonb",
    "payload": "jsonb NOT NULL",
}

NETWORKS_DDL = (
    f"CREATE TABLE IF NOT EXISTS {NETWORKS_TABLE} ("
    + ", ".join(f"{c} {t}" for c, t in NETWORKS_COLUMNS.items())
    + ");"
)

STATIONS_DDL = (
    f"CREATE TABLE IF NOT EXISTS {STATIONS_TABLE} ("
    + ", ".join(f"{c} {t}" for c, t in STATIONS_COLUMNS.items())
    + ", PRIMARY KEY (network_id, station_id)"
    + ");"
)

# Каталог с данными: рядом с config/, т.е. syomin/syomin_final_3sem/data/
_CITYBIKES_DATA_DIR = Path(__file__).resolve().parents[1] / "data"
NETWORKS_JSON_FILE = str(_CITYBIKES_DATA_DIR / "networks.json")
# выберал один файл из stations_output - "stations_beryl-west-midlands"
STATIONS_JSON_FILE = str(_CITYBIKES_DATA_DIR / "stations_output" / "stations_beryl-west-midlands.json")