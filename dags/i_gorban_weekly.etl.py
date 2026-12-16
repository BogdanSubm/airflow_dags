from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook


# Настройки DAG
DEFAULT_ARGS = {
    'owner': 'garrybongo',
    'retries': 2,
    'retry_delay': 600,
    'start_date': datetime(2024, 11, 11),
}


# Константы
API_URL = "https://b2b.itresume.ru/api/statistics"

RAW_TABLE = 'public.garrybongo_raw'
AGG_TABLE = 'public.garrybongo_agg'

BUCKET_NAME = 'default-storage'


# 1. Функция для создания таблиц в PostgreSQL
def create_tables():

    import psycopg2 as pg

    # Получаем параметры подключения к PostgreSQL
    connection = BaseHook.get_connection('conn_pg')

    # Подключаемся к PostgreSQL
    with pg.connect(
        dbname='etl',
        user=connection.login,
        password=connection.password,
        host=connection.host,
        port=connection.port,
        connect_timeout=600
    ) as conn:

        cursor = conn.cursor()

        # Создаем таблицу для сырых данных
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

        # Создаем таблицу для агрегированных данных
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

        print('Таблицы успешно созданы')


# 2. Функция для загрузки данных из API в PostgreSQL
def load_from_api(**context):

    import requests
    import pendulum
    import psycopg2 as pg
    import ast

    # Формируем параметры запроса за неделю
    payload = {
        'client': 'Skillfactory',
        'client_key': 'YOUR_CLIENT_KEY',
        'start': context['ds'],
        'end': pendulum.parse(context['ds']).add(days=7).to_date_string(),
    }

    # Отправляем запрос к API
    response = requests.get(API_URL, params=payload, timeout=60)

    # Проверяем статус ответа
    if response.status_code != 200:
        raise ValueError(f'Ошибка API: {response.status_code}')

    # Преобразуем ответ в список словарей
    data = response.json()

    # Проверяем наличие данных
    if not isinstance(data, list) or not data:
        raise ValueError('API не вернул данные')

    print(f'Получено записей: {len(data)}')

    # Получаем параметры подключения к PostgreSQL
    connection = BaseHook.get_connection('conn_pg')

    # Подключаемся к PostgreSQL
    with pg.connect(
        dbname='etl',
        user=connection.login,
        password=connection.password,
        host=connection.host,
        port=connection.port,
        connect_timeout=600
    ) as conn:

        cursor = conn.cursor()

        # Удаляем ранее загруженные данные за отчетную неделю
        # Обеспечиваем идемпотентность
        cursor.execute(f"""
            DELETE FROM {RAW_TABLE}
            WHERE created_at >= %s
              AND created_at < %s
        """, (payload['start'], payload['end']))

        print(f'Удалено записей: {cursor.rowcount}')

        # Счетчик загруженных записей
        count = 0

        # Перебираем полученные данные
        for el in data:

            # Проверяем принадлежность записи отчетной неделе
            created_date = pendulum.parse(
                el['created_at']
            ).to_date_string()

            if not payload['start'] <= created_date < payload['end']:
                continue

            # Извлекаем вложенные параметры
            passback_params = el.get('passback_params') or {}

            if isinstance(passback_params, str):
                passback_params = ast.literal_eval(passback_params)

            # Формируем строку для вставки
            row = [
                el.get('lti_user_id'),
                True if el.get('is_correct') == 1 else False,
                el.get('attempt_type'),
                el.get('created_at'),
                passback_params.get('oauth_consumer_key'),
                passback_params.get('lis_result_sourcedid'),
                passback_params.get('lis_outcome_service_url')
            ]

            # Вставляем данные в таблицу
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

            count += 1

        # Если за отчетную неделю нет записей,
        # отменяем изменения с помощью исключения
        if count == 0:
            raise ValueError('Нет данных за отчетную неделю')

        # Фиксируем изменения
        conn.commit()

        print(f'Загружено записей: {count}')


# 3. Функция для агрегации данных в PostgreSQL
def aggregate_data(**context):

    import psycopg2 as pg
    import pendulum

    # Определяем границы отчетной недели
    date_from = context['ds']
    date_to = pendulum.parse(context['ds']).add(days=7).to_date_string()

    # Получаем параметры подключения к PostgreSQL
    connection = BaseHook.get_connection('conn_pg')

    # Подключаемся к PostgreSQL
    with pg.connect(
        dbname='etl',
        user=connection.login,
        password=connection.password,
        host=connection.host,
        port=connection.port,
        connect_timeout=600
    ) as conn:

        cursor = conn.cursor()

        # Удаляем предыдущие агрегаты за отчетную неделю
        # Обеспечиваем идемпотентность
        cursor.execute(f"""
            DELETE FROM {AGG_TABLE}
            WHERE week_start = %s
        """, (date_from,))

        print(f'Удалено записей: {cursor.rowcount}')

        # Рассчитываем агрегаты и записываем их в таблицу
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


# 4. Функция для выгрузки агрегированных данных в MinIO
def upload_to_s3(**context):

    import psycopg2 as pg
    import boto3
    import csv
    import io
    from botocore.client import Config

    # Определяем дату начала отчетной недели
    date_from = context['ds']

    # Получаем параметры подключения к PostgreSQL
    connection = BaseHook.get_connection('conn_pg')

    # Подключаемся к PostgreSQL
    with pg.connect(
        dbname='etl',
        user=connection.login,
        password=connection.password,
        host=connection.host,
        port=connection.port,
        connect_timeout=600
    ) as conn:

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
            ORDER BY
                lti_user_id,
                attempt_type
        """, (date_from,))

        # Получаем все строки результата запроса
        data = cursor.fetchall()

        # Получаем названия столбцов
        columns = [desc[0] for desc in cursor.description]

        print(f'Получено записей: {len(data)}')

    # Проверяем наличие данных
    if not data:
        raise ValueError('Нет данных для выгрузки в CSV')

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


# 5. Создаем DAG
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

    # Последовательность выполнения задач
    (
        dag_start
        >> create_tables_task
        >> load_from_api_task
        >> aggregate_data_task
        >> upload_to_s3_task
        >> dag_end
    )