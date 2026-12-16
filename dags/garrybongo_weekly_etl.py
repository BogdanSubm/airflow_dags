from datetime import datetime, timedelta, timezone
from contextlib import closing

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook

DEFAULT_ARGS = {
    'owner': 'garrybongo',
    'retries': 2,
    'retry_delay': timedelta(minutes=10),
    'start_date': datetime(2024, 11, 11, tzinfo=timezone.utc),
}

API_URL = "https://b2b.itresume.ru/api/statistics"

RAW_TABLE = 'public.garrybongo_raw'
AGG_TABLE = 'public.garrybongo_agg'

BUCKET_NAME = 'default-storage'


def week_bounds(context):
    # Для ручного и планового запуска используем начало интервала Airflow.
    start = context['data_interval_start'].astimezone(timezone.utc).date()
    start -= timedelta(days=start.weekday())
    return start.isoformat(), (start + timedelta(days=7)).isoformat()


def create_tables():
    import psycopg2 as pg

    connection = BaseHook.get_connection('conn_pg')

    with closing(pg.connect(
        dbname='etl',
        user=connection.login,
        password=connection.password,
        host=connection.host,
        port=connection.port,
        connect_timeout=30
    )) as conn, conn:

        cursor = conn.cursor()

        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {RAW_TABLE} (
                lti_user_id             TEXT,
                is_correct              BOOLEAN,
                attempt_type            TEXT,
                created_at              TIMESTAMP,
                oauth_consumer_key      TEXT,
                lis_result_sourcedid    TEXT,
                lis_outcome_service_url TEXT
            );
        """)

        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {AGG_TABLE} (
                week_start              DATE,
                lti_user_id             TEXT,
                attempt_type            TEXT,
                attempt_count           INTEGER,
                success_count           INTEGER,
                failed_count            INTEGER,
                success_rate            NUMERIC(5, 2),
                first_attempt           TIMESTAMP,
                last_attempt            TIMESTAMP
            );
        """)

        conn.commit()


# Функция для загрузки данных из API в PostgreSQL
def load_from_api(**context):

    import requests
    import psycopg2 as pg
    import ast

    import json

    date_from, date_to = week_bounds(context)
    # Формируем параметры запроса за неделю
    payload = {
        'client': 'Skillfactory',
        'client_key': 'M2MGWS',
        'start': date_from,
        'end': date_to,
    }

    # Получаем данные из API
    try:
        response = requests.get(API_URL, params=payload, timeout=60, allow_redirects=False)
        if response.status_code != 200:
            raise RuntimeError(f'API вернул HTTP {response.status_code}')
        data = response.json()
    except requests.exceptions.SSLError:
        raise RuntimeError('Ошибка TLS. Проверьте адрес API и сертификат сервера.') from None
    except (requests.RequestException, ValueError):
        raise RuntimeError('Запрос к API не удался или ответ не является JSON') from None

    if not isinstance(data, list) or not data:
        raise ValueError('API не вернул записи. Прежние данные сохранены.')

    # Подготавливаем всю неделю до DELETE. Правая граница исключается.
    rows = []
    for el in data:
        created = datetime.fromisoformat(el['created_at'].replace('Z', '+00:00'))
        if created.tzinfo is not None:
            created = created.astimezone(timezone.utc).replace(tzinfo=None)
        if not date_from <= created.date().isoformat() < date_to:
            continue

        params = el.get('passback_params') or {}
        if isinstance(params, str):
            try:
                params = json.loads(params)
            except json.JSONDecodeError:
                params = ast.literal_eval(params)
        if not isinstance(params, dict):
            raise ValueError('Неверный формат passback_params')

        correct = el.get('is_correct')
        if correct not in (0, 1, '0', '1'):
            raise ValueError('Неизвестное значение is_correct')
        rows.append((
            el.get('lti_user_id'),
            correct in (1, '1'),
            el.get('attempt_type'),
            created,
            params.get('oauth_consumer_key'),
            params.get('lis_result_sourcedid'),
            params.get('lis_outcome_service_url')
        ))

    if not rows:
        raise ValueError('За выбранную неделю записей нет. Прежние данные сохранены.')

    # Получаем параметры подключения из Airflow Connections
    connection = BaseHook.get_connection('conn_pg')

    # Подключаемся к PostgreSQL
    with closing(pg.connect(
        dbname='etl',
        user=connection.login,
        password=connection.password,
        host=connection.host,
        port=connection.port,
        connect_timeout=30
    )) as conn, conn:

        cursor = conn.cursor()

        # Удаляем старые данные за отчетную неделю
        # Обеспечиваем идемпотентность
        cursor.execute(f"""
            DELETE FROM {RAW_TABLE}
            WHERE created_at >= %s
              AND created_at < %s
        """, (payload['start'], payload['end']))

        print(f'Удалено записей: {cursor.rowcount}')

        for row in rows:
            cursor.execute(f"""
                INSERT INTO {RAW_TABLE} (
                    lti_user_id,
                    is_correct,
                    attempt_type,
                    created_at,
                    oauth_consumer_key,
                    lis_result_sourcedid,
                    lis_outcome_service_url
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, row)

        # Фиксируем изменения
        conn.commit()

        print('Загрузка данных в PostgreSQL завершена')


# Функция для агрегации данных в PostgreSQL
def aggregate_data(**context):

    import psycopg2 as pg

    # Определяем границы отчетной недели
    date_from, date_to = week_bounds(context)

    # Получаем параметры подключения из Airflow Connections
    connection = BaseHook.get_connection('conn_pg')

    # Подключаемся к PostgreSQL
    with closing(pg.connect(
        dbname='etl',
        user=connection.login,
        password=connection.password,
        host=connection.host,
        port=connection.port,
        connect_timeout=30
    )) as conn, conn:

        cursor = conn.cursor()

        # Удаляем предыдущие агрегаты за отчетную неделю
        # Обеспечиваем идемпотентность
        cursor.execute(f"""
            DELETE FROM {AGG_TABLE}
            WHERE week_start = %s
        """, (date_from,))

        # Рассчитываем агрегаты и записываем в таблицу
        cursor.execute(f"""
            INSERT INTO {AGG_TABLE} (
                week_start,
                lti_user_id,
                attempt_type,
                attempt_count,
                success_count,
                failed_count,
                success_rate,
                first_attempt,
                last_attempt
            )
            SELECT
                %s::date AS week_start,
                lti_user_id,
                attempt_type,
                COUNT(*) AS attempt_count,
                COUNT(*) FILTER (
                    WHERE is_correct = TRUE
                ) AS success_count,
                COUNT(*) FILTER (
                    WHERE is_correct = FALSE
                ) AS failed_count,
                ROUND(
                    COUNT(*) FILTER (WHERE is_correct = TRUE)
                    * 100.0 / COUNT(*), 2
                ) AS success_rate,
                MIN(created_at) AS first_attempt,
                MAX(created_at) AS last_attempt
            FROM {RAW_TABLE}
            WHERE created_at >= %s
              AND created_at < %s
            GROUP BY
                lti_user_id,
                attempt_type
        """, (date_from, date_from, date_to))

        print(f'Добавлено записей: {cursor.rowcount}')

        # Фиксируем изменения
        conn.commit()

        print('Агрегация данных завершена')


# Функция для выгрузки агрегированных данных в MinIO
def upload_to_s3(**context):

    import psycopg2 as pg
    import boto3
    import csv
    import io
    from botocore.client import Config

    # Определяем дату начала отчетной недели
    date_from, _ = week_bounds(context)

    # Получаем параметры подключения к PostgreSQL
    connection = BaseHook.get_connection('conn_pg')

    # Подключаемся к PostgreSQL
    with closing(pg.connect(
        dbname='etl',
        user=connection.login,
        password=connection.password,
        host=connection.host,
        port=connection.port,
        connect_timeout=30
    )) as conn, conn:

        cursor = conn.cursor()

        # Получаем агрегированные данные за отчетную неделю
        cursor.execute(f"""
            SELECT
                week_start,
                lti_user_id,
                attempt_type,
                attempt_count,
                success_count,
                failed_count,
                success_rate,
                first_attempt,
                last_attempt
            FROM {AGG_TABLE}
            WHERE week_start = %s
            ORDER BY lti_user_id, attempt_type
        """, (date_from,))

        # Получаем все строки результата запроса
        data = cursor.fetchall()

        # Получаем названия столбцов
        columns = [desc[0] for desc in cursor.description]

        print(f'Получено записей: {len(data)}')

    if not data:
        raise ValueError('Нет агрегатов. CSV не перезаписан.')

    # Создаем текстовый буфер в оперативной памяти
    csv_buffer = io.StringIO()

    # Создаем объект для записи CSV
    writer = csv.writer(csv_buffer)

    # Записываем заголовки столбцов
    writer.writerow(columns)

    # Записываем данные
    writer.writerows(data)

    # Получаем параметры подключения к MinIO
    connection_s3 = BaseHook.get_connection('conn_s3')

    # Создаем клиент S3
    s3 = boto3.client(
        's3',
        endpoint_url=connection_s3.host,
        aws_access_key_id=connection_s3.login,
        aws_secret_access_key=connection_s3.password,
        config=Config(signature_version='s3v4')
    )

    # Формируем имя файла
    file_name = f'garrybongo/aggregated_{date_from}.csv'

    # Загружаем CSV-файл в MinIO
    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=file_name,
        Body=csv_buffer.getvalue().encode('utf-8'),
        ContentType='text/csv'
    )

    print(f'Файл {file_name} успешно загружен в MinIO')


# Создаем DAG
with DAG(
    dag_id='garrybongo_weekly_etl',
    tags=['garrybongo', 'practice'],
    schedule='0 0 * * 1',
    default_args=DEFAULT_ARGS,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1
) as dag:

    # Начало выполнения DAG
    dag_start = EmptyOperator(
        task_id='dag_start'
    )

    # Создание таблиц в PostgreSQL
    create_tables_task = PythonOperator(
        task_id='create_tables',
        python_callable=create_tables
    )

    # Загрузка данных из API в PostgreSQL
    load_from_api_task = PythonOperator(
        task_id='load_from_api',
        python_callable=load_from_api
    )

    # Агрегация данных в PostgreSQL
    aggregate_data_task = PythonOperator(
        task_id='aggregate_data',
        python_callable=aggregate_data
    )

    # Выгрузка агрегированных данных в MinIO
    upload_to_s3_task = PythonOperator(
        task_id='upload_to_s3',
        python_callable=upload_to_s3
    )

    # Завершение выполнения DAG
    dag_end = EmptyOperator(
        task_id='dag_end'
    )

    # Определяем последовательность выполнения задач
    (
        dag_start
        >> create_tables_task
        >> load_from_api_task
        >> aggregate_data_task
        >> upload_to_s3_task
        >> dag_end
    )
