from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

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

    build_obt = BashOperator(
        task_id='build_obt',
        bash_command=(
            'spark-submit --master local[*] '
            '--jars /opt/airflow/dags/a_nikiforuk/postgresql-42.7.2.jar '
            '--name a_nikiforuk_citybikes_obt '
            '/opt/airflow/dags/a_nikiforuk/a_nikiforuk_build_obt.py '
            '{{ conn.conn_pg.host }} '
            '{{ conn.conn_pg.port }} '
            '{{ conn.conn_pg.login }} '
            '{{ conn.conn_pg.password }}'
        ),
    )

    check_dm = BashOperator(
        task_id='check_dm',
        bash_command='hdfs dfs -ls /user/a_nikiforuk/dm && hdfs dfs -count /user/a_nikiforuk/dm',
    )

    dag_start >> build_obt >> check_dm >> dag_end
