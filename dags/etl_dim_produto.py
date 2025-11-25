from airflow import DAG
from airflow.providers.odbc.hooks.odbc import OdbcHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
import pandas as pd

def extrair_e_carregar():
    # Conexão com SQL Server
    sql_hook = OdbcHook(odbc_conn_id="sqlserver_conn")
    query = """
        SELECT
            IDProduto AS id_produto,
            Nome AS nm_produto,
            NumeroProduto AS codigo,
            Cor
        FROM Producao.Produto
    """
    df = sql_hook.get_pandas_df(query)

    # Conexão com PostgreSQL
    pg_hook = PostgresHook(postgres_conn_id="postgres_dw")
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    # Limpar tabela destino
    cursor.execute("DELETE FROM dm_produto.dim_produto")

    # Inserir dados
    for _, row in df.iterrows():
        cursor.execute("""
            INSERT INTO dm_produto.dim_produto (
                id_produto, nm_produto, codigo, categoria
            ) VALUES (%s, %s, %s, %s)
        """, (
            row["id_produto"],
            row["nm_produto"],
            row["codigo"],
            row["Cor"]  # usando 'Cor' como categoria
        ))

    conn.commit()
    cursor.close()
    conn.close()

# Definição da DAG
with DAG(
    dag_id="etl_dim_produto",
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    tags=["ETL", "dim_produto"],
) as dag:

    tarefa_etl = PythonOperator(
        task_id="extrair_e_carregar_dim_produto",
        python_callable=extrair_e_carregar,
    )
