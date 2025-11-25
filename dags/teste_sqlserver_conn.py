from airflow import DAG
from airflow.providers.odbc.hooks.odbc import OdbcHook
from airflow.operators.python import PythonOperator
from datetime import datetime

def testar_conexao():
    hook = OdbcHook(odbc_conn_id='sqlserver_conn')
    conn = hook.get_conn()
    cursor = conn.cursor()
    cursor.execute("SELECT TOP 5 Nome FROM Producao.Produto")
    resultados = cursor.fetchall()
    for linha in resultados:
        print(linha)

with DAG(
    dag_id='teste_sqlserver_conn',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['teste', 'sqlserver'],
) as dag:

    testar = PythonOperator(
        task_id='testar_conexao',
        python_callable=testar_conexao
    )
