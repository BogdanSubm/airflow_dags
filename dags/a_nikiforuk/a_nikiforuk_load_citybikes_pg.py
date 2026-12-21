from datetime import datetime
import json
import logging
import os

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook

from nikifforushkina_PostgresOperator import PostgresOperator

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    'owner': 'a_nikiforuk',
    'retries': 2,
    'retry_delay': 600,
    'start_date': datetime(2026, 6, 1),
}

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
NETWORKS_FILE = os.path.join(BASE_DIR, 'data', 'networks.json')
STATIONS_DIR = os.path.join(BASE_DIR, 'data', 'stations_output')


def get_pg_conn():
    import psycopg2 as pg

    connection = BaseHook.get_connection('conn_pg')
    return pg.connect(
        dbname='etl',
        sslmode='disable',
        user=connection.login,
        password=connection.password,
        host=connection.host,
        port=connection.port,
        connect_timeout=600,
        keepalives_idle=600,
        tcp_user_timeout=600,
    )


def load_networks():
    with open(NETWORKS_FILE, encoding='utf-8') as f:
        networks = json.load(f)['networks']

    logger.info('Прочитано сетей: %s', len(networks))

    with get_pg_conn() as conn:
        cursor = conn.cursor()
        cursor.execute('DELETE FROM a_nikiforuk_stations;')
        cursor.execute('DELETE FROM a_nikiforuk_networks;')

        for n in networks:
            cursor.execute(
                """
                INSERT INTO a_nikiforuk_networks (
                    id, name, location, href, company, gbfs_href,
                    system, source, license, ebikes, scooters, instances
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    n.get('id'),
                    n.get('name'),
                    json.dumps(n.get('location')) if n.get('location') is not None else None,
                    n.get('href'),
                    json.dumps(n.get('company')) if n.get('company') is not None else None,
                    n.get('gbfs_href'),
                    n.get('system'),
                    json.dumps(n.get('source')) if n.get('source') is not None else None,
                    json.dumps(n.get('license')) if n.get('license') is not None else None,
                    n.get('ebikes'),
                    n.get('scooters'),
                    json.dumps(n.get('instances')) if n.get('instances') is not None else None,
                ),
            )

        conn.commit()

    logger.info('Сети загружены в a_nikiforuk_networks')


def load_stations():
    files = [name for name in os.listdir(STATIONS_DIR) if name.endswith('.json')]
    logger.info('Найдено файлов станций: %s', len(files))

    with get_pg_conn() as conn:
        cursor = conn.cursor()
        cursor.execute('DELETE FROM a_nikiforuk_stations;')

        total = 0
        for filename in files:
            network_id = filename.replace('stations_', '').replace('.json', '')
            path = os.path.join(STATIONS_DIR, filename)

            with open(path, encoding='utf-8') as f:
                stations = json.load(f).get('stations') or []

            if not stations:
                logger.info('Нет станций в файле %s', filename)
                continue

            for i, s in enumerate(stations):
                extra = s.get('extra') or {}
                station_id = f"{network_id}_{extra.get('uid', i)}_{i}"

                cursor.execute(
                    """
                    INSERT INTO a_nikiforuk_stations (
                        station_id, network_id, name, latitude, longitude,
                        timestamp, free_bikes, empty_slots, extra
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        station_id,
                        network_id,
                        s.get('name'),
                        s.get('latitude'),
                        s.get('longitude'),
                        s.get('timestamp'),
                        s.get('free_bikes', s.get('bikes')),
                        s.get('empty_slots', s.get('free')),
                        json.dumps(extra) if extra else None,
                    ),
                )
                total += 1

        conn.commit()

    logger.info('Станций загружено: %s', total)


with DAG(
    dag_id='a_nikiforuk_load_citybikes_pg',
    tags=['a_nikiforuk', 'citybikes'],
    schedule=None,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    max_active_tasks=1,
    catchup=False,
) as dag:

    dag_start = EmptyOperator(task_id='dag_start')
    dag_end = EmptyOperator(task_id='dag_end')

    create_networks = PostgresOperator(
        task_id='create_networks',
        sql="""
            CREATE TABLE IF NOT EXISTS a_nikiforuk_networks (
                id          TEXT PRIMARY KEY,
                name        TEXT,
                location    JSONB,
                href        TEXT,
                company     JSONB,
                gbfs_href   TEXT,
                system      TEXT,
                source      JSONB,
                license     JSONB,
                ebikes      BOOLEAN,
                scooters    BOOLEAN,
                instances   JSONB
            );
        """,
    )

    create_stations = PostgresOperator(
        task_id='create_stations',
        sql="""
            CREATE TABLE IF NOT EXISTS a_nikiforuk_stations (
                station_id   TEXT PRIMARY KEY,
                network_id   TEXT NOT NULL,
                name         TEXT,
                latitude     DOUBLE PRECISION,
                longitude    DOUBLE PRECISION,
                timestamp    TEXT,
                free_bikes   INTEGER,
                empty_slots  INTEGER,
                extra        JSONB
            );
        """,
    )

    load_networks_task = PythonOperator(
        task_id='load_networks',
        python_callable=load_networks,
    )

    load_stations_task = PythonOperator(
        task_id='load_stations',
        python_callable=load_stations,
    )

    dag_start >> create_networks >> create_stations >> load_networks_task >> load_stations_task >> dag_end
