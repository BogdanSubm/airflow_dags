from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

DEFAULT_ARGS = {
    'owner': 'a_nikiforuk',
    'retries': 2,
    'retry_delay': 600,
    'start_date': datetime(2026, 6, 1),
}


with DAG(
    dag_id='a_nikiforuk_build_citybikes_obt',
    tags=['a_nikiforuk', 'citybikes'],
    schedule=None,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    max_active_tasks=1,
    catchup=False,
) as dag:

    dag_start = EmptyOperator(task_id='dag_start')
    dag_end = EmptyOperator(task_id='dag_end')

    build_obt = SparkSubmitOperator(
        task_id='build_obt',
        application='/opt/airflow/dags/a_nikiforuk/a_nikiforuk_build_obt.py',
        name='a_nikiforuk_citybikes_obt',
        conn_id='spark_default',
        verbose=True,
        jars='/opt/airflow/dags/a_nikiforuk/postgresql-42.7.2.jar',
        conf={
            'spark.master': 'spark://172.20.20.15:7077',
            'spark.executor.memory': '1g',
            'spark.driver.memory': '1g',
        },
        application_args=[
            '{{ conn.conn_pg.host }}',
            '{{ conn.conn_pg.port }}',
            '{{ conn.conn_pg.login }}',
            '{{ conn.conn_pg.password }}',
        ],
    )

    dag_start >> build_obt >> dag_end
