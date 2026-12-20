from datetime import datetime
import json
import logging

from psycopg2.extras import Json

from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

from syomin.syomin_final_3sem.config.syomin_config import (
    NETWORKS_TABLE,
    STATIONS_TABLE,
    NETWORKS_DDL,
    STATIONS_DDL,
    NETWORKS_JSON_FILE,
    STATIONS_JSON_FILE,
)

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    'owner': 'syomin',
    'retries': 2,
    'retry_delay': 600,
    'start_date': datetime(2025, 1, 1),
}

NETWORKS_COLS = [
    "id", "name", "location", "href", "company", "gbfs_href",
    "system", "source", "ebikes", "license", "instances", "scooters",
    "payload",
]
NETWORKS_JSON_COLS = {"location", "company", "license", "instances"}

STATIONS_COLS = [
    "network_id", "station_id", "name", "latitude", "longitude",
    "timestamp", "free_bikes", "empty_slots", "extra", "payload",
]


def load_networks() -> None:
    logger.info("Читаем %s", NETWORKS_JSON_FILE)
    with open(NETWORKS_JSON_FILE, 'r', encoding='utf-8') as f:
        data = json.load(f)

    networks = data.get("networks", [])
    logger.info("Найдено %s сетей", len(networks))

    placeholders = ", ".join(["%s"] * len(NETWORKS_COLS))
    cols_str = ", ".join(NETWORKS_COLS)
    update_cols = ", ".join(
        f"{c} = EXCLUDED.{c}" for c in NETWORKS_COLS if c != "id"
    )
    query = f"""
        INSERT INTO {NETWORKS_TABLE} ({cols_str})
        VALUES ({placeholders})
        ON CONFLICT (id) DO UPDATE SET {update_cols};
    """

    rows = []
    for net in networks:
        row = []
        for col in NETWORKS_COLS:
            if col == "payload":
                row.append(Json(net))
            else:
                val = net.get(col)
                if col in NETWORKS_JSON_COLS and val is not None:
                    val = Json(val)
                row.append(val)
        rows.append(tuple(row))

    hook = PostgresHook(postgres_conn_id='conn_pg')
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.executemany(query, rows)
            conn.commit()
    logger.info("Загружено %s записей в %s", len(rows), NETWORKS_TABLE)


def load_stations() -> None:
    logger.info("Читаем %s", STATIONS_JSON_FILE)
    with open(STATIONS_JSON_FILE, 'r', encoding='utf-8') as f:
        data = json.load(f)

    network_block = data.get("network") if isinstance(data, dict) else None
    if network_block is None:
        raise ValueError(
            f"В файле {STATIONS_JSON_FILE} нет ключа 'network'. "
            "Ожидается стандартный ответ CityBikes API."
        )

    network_id = network_block.get("id")
    if not network_id:
        raise ValueError(f"Не найден network.id в {STATIONS_JSON_FILE}")

    stations = network_block.get("stations", [])
    logger.info("Найдено %s станций для сети %s", len(stations), network_id)

    placeholders = ", ".join(["%s"] * len(STATIONS_COLS))
    cols_str = ", ".join(STATIONS_COLS)
    update_cols = ", ".join(
        f"{c} = EXCLUDED.{c}"
        for c in STATIONS_COLS
        if c not in ("network_id", "station_id")
    )
    query = f"""
        INSERT INTO {STATIONS_TABLE} ({cols_str})
        VALUES ({placeholders})
        ON CONFLICT (network_id, station_id) DO UPDATE SET {update_cols};
    """

    rows, skipped = [], 0
    for st in stations:
        station_id = st.get("id")
        if not station_id:
            skipped += 1
            logger.warning("Станция без id пропущена: %s", st.get("name"))
            continue
        extra = st.get("extra")
        rows.append((
            network_id,
            station_id,
            st.get("name"),
            st.get("latitude"),
            st.get("longitude"),
            st.get("timestamp"),
            st.get("free_bikes"),
            st.get("empty_slots"),
            Json(extra) if extra is not None else None,
            Json(st),
        ))

    hook = PostgresHook(postgres_conn_id='conn_pg')
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.executemany(query, rows)
            conn.commit()
    logger.info(
        "Загружено %s станций в %s (пропущено %s)",
        len(rows), STATIONS_TABLE, skipped,
    )


with DAG(
    dag_id='syomin_load_citybikes',
    tags=['final', 'syomin'],
    description='Загрузка networks и stations из CityBikes (json) в PostgreSQL (Задание 1)',
    schedule='@once',
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    max_active_tasks=1,
    catchup=False,
) as dag:

    dag_start = EmptyOperator(task_id='dag_start')
    dag_end = EmptyOperator(task_id='dag_end')

    create_networks = PostgresOperator(
        task_id='create_networks',
        postgres_conn_id='conn_pg',
        sql=NETWORKS_DDL,
    )
    create_stations = PostgresOperator(
        task_id='create_stations',
        postgres_conn_id='conn_pg',
        sql=STATIONS_DDL,
    )

    load_networks_task = PythonOperator(
        task_id='load_networks',
        python_callable=load_networks,
    )
    load_stations_task = PythonOperator(
        task_id='load_stations',
        python_callable=load_stations,
    )

    dag_start >> create_networks >> create_stations
    create_stations >> load_networks_task >> load_stations_task >> dag_end