from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from datetime import datetime

def testar_conexao():
    hook = PostgresHook(postgres_conn_id='postgres_dw')
    conn = hook.get_conn()
    cursor = conn.cursor()
    cursor.execute("SELECT 1;")
    print("Conexão OK:", cursor.fetchone())
    cursor.close()
    conn.close()

dag = DAG(
    dag_id='teste_conexao_postgres',
    start_date=datetime(2023, 1, 1),
    schedule=None,  # substitui o antigo schedule_interval
    catchup=False
)

PythonOperator(
    task_id='testar_conexao',
    python_callable=testar_conexao,
    dag=dag
)
