"""
Regras de negócio das camadas Silver e Gold, isoladas em funções puras
(recebem e devolvem DataFrames Spark) para que possam ser testadas com
pytest sem precisar de um cluster Databricks real — só PySpark local.

Os notebooks em `src/notebooks/` importam essas funções e cuidam apenas da
parte específica do Databricks (Auto Loader, MERGE em Delta, widgets, etc.).
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def limpar_vendas(df_bronze: DataFrame) -> DataFrame:
    """Limpa e tipa os pedidos vindos da camada Bronze.

    Regras:
    - Tipagem (datas como `date`, valores como `double`)
    - Descarta pedidos com quantidade ou valor unitário inválidos (<= 0)
    - Remove duplicatas por `pedido_id`, mantendo o registro mais recente
      (útil quando o mesmo pedido aparece em mais de um arquivo de origem)
    - Calcula `valor_total`
    """
    df = (
        df_bronze.withColumn("data_pedido", F.to_date("data_pedido"))
        .withColumn("quantidade", F.col("quantidade").cast("int"))
        .withColumn("valor_unitario", F.col("valor_unitario").cast("double"))
        .filter((F.col("quantidade") > 0) & (F.col("valor_unitario") > 0))
        .withColumn("valor_total", F.col("quantidade") * F.col("valor_unitario"))
    )

    if "data_ingestao" in df.columns:
        janela_mais_recente = df.groupBy("pedido_id").agg(
            F.max("data_ingestao").alias("data_ingestao")
        )
        df = df.join(janela_mais_recente, on=["pedido_id", "data_ingestao"], how="inner")

    return df.dropDuplicates(["pedido_id"])


def agregar_vendas_gold(df_silver: DataFrame) -> DataFrame:
    """Agrega a camada Silver em métricas diárias por UF, prontas para BI."""
    return (
        df_silver.groupBy("data_pedido", "cliente_uf")
        .agg(
            F.count("pedido_id").alias("qtd_pedidos"),
            F.sum("quantidade").alias("itens_vendidos"),
            F.round(F.sum("valor_total"), 2).alias("valor_total_vendido"),
            F.round(F.avg("valor_total"), 2).alias("ticket_medio"),
        )
        .orderBy("data_pedido", "cliente_uf")
    )
