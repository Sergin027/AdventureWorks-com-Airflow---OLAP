from airflow import DAG
from airflow.providers.odbc.hooks.odbc import OdbcHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
import pandas as pd

def extrair_e_carregar_fato_vendas_teste():
    # Conexão com SQL Server
    sql_hook = OdbcHook(odbc_conn_id="sqlserver_conn")
    query = """
        SELECT
            pd.IDProduto AS id_produto,
            c.CustomerID AS id_cliente,
            pc.IDVendedor AS id_vendedor,
            pc.IDTerritorio AS id_territorio,
            pd.OrderQty AS quantidade,
            pd.LineTotal AS valor_venda,
            pc.DataPedido AS data_modificacao
        FROM Vendas.PedidoVendaDetalhe pd
        JOIN Vendas.PedidoVendaCabecalho pc ON pd.IDPedidoVenda = pc.SalesOrderID
        JOIN Vendas.Cliente c ON pc.IDCliente = c.CustomerID
    """
    df = sql_hook.get_pandas_df(query)
    print(f"[LOG] Total de registros extraídos do SQL Server: {len(df)}")

    # Conexão com PostgreSQL
    pg_hook = PostgresHook(postgres_conn_id="postgres_dw")
    conn = pg_hook.get_conn()
    cursor = conn.cursor()

    # Validação de produtos
    df_dim = pd.read_sql("SELECT id_produto FROM dm_produto.dim_produto", conn)
    print(f"[LOG] Total de produtos na dimensão dm_produto: {len(df_dim)}")

    df_filtrado = df[df["id_produto"].isin(df_dim["id_produto"])]
    print(f"[LOG] Total de registros após filtro de produtos válidos: {len(df_filtrado)}")

    if df_filtrado.empty:
        print("[ALERTA] Nenhum registro passou no filtro. Nada será inserido.")
        cursor.close()
        conn.close()
        return

    produtos_faltando = set(df["id_produto"]) - set(df_dim["id_produto"])
    print(f"[LOG] Produtos que não estão na dimensão dm_produto: {produtos_faltando}")

    print("[LOG] Exemplo de dados que seriam inseridos:")
    print(df_filtrado.head(10).to_string())

    # Inserção na tabela de teste
    contador = 0
    for _, row in df_filtrado.iterrows():
        try:
            id_data_int = int(row["data_modificacao"].strftime("%Y%m%d")) if pd.notnull(row["data_modificacao"]) else None

            cursor.execute("""
                INSERT INTO dm_produto.fato_vendas_teste (
                    id_produto, id_cliente, id_vendedor, id_territorio,
                    quantidade, valor_venda, id_data
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            """, (
                row["id_produto"],
                row["id_cliente"],
                row["id_vendedor"],
                row["id_territorio"],
                row["quantidade"],
                row["valor_venda"],
                id_data_int
            ))
            contador += 1
        except Exception as e:
            print(f"[ERRO] Falha ao inserir linha: {e}")

    conn.commit()
    cursor.close()
    conn.close()
    print(f"[LOG] Inserção concluída. Total inserido: {contador}")

# Definição da DAG
with DAG(
    dag_id="etl_fato_vendas_teste",
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    tags=["ETL", "fato_vendas", "teste"],
) as dag:

    tarefa_etl_teste = PythonOperator(
        task_id="extrair_e_carregar_fato_vendas_teste",
        python_callable=extrair_e_carregar_fato_vendas_teste
    )
