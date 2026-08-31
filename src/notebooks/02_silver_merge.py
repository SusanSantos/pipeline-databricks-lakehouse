# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — Upsert incremental com MERGE
# MAGIC
# MAGIC Lê a tabela Bronze como um **stream** e aplica um `MERGE` (upsert) na
# MAGIC tabela Silver a cada micro-lote, usando `foreachBatch` — o padrão
# MAGIC recomendado pela Databricks para transformar streams em upserts
# MAGIC transacionais em Delta Lake.
# MAGIC
# MAGIC Isso evita duplicar pedidos que já existem na Silver (ex: quando o
# MAGIC sistema de origem reenvia um pedido corrigido) e evita reprocessar a
# MAGIC tabela inteira a cada execução.

# COMMAND ----------

import sys

sys.path.append("/Workspace/Repos/pipeline-databricks-lakehouse/src")
sys.path.append("../../src")

from delta.tables import DeltaTable  # noqa: E402

from transformations.catalog import nome_tabela  # noqa: E402
from transformations.silver_gold import limpar_vendas  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("checkpoint_path", "/Volumes/main/checkpoints/vendas", "Pasta de checkpoint")
dbutils.widgets.text("catalog", "", "Catálogo do Unity Catalog (opcional)")

checkpoint_path = dbutils.widgets.get("checkpoint_path")
catalog = dbutils.widgets.get("catalog") or None

tabela_bronze = nome_tabela("bronze", "vendas", catalog)
tabela_silver = nome_tabela("silver", "vendas", catalog)

# COMMAND ----------

# MAGIC %md ## Garante que a tabela Silver existe antes do primeiro MERGE

# COMMAND ----------

schema_bronze, schema_silver = tabela_bronze.rsplit(".", 1)[0], tabela_silver.rsplit(".", 1)[0]
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_silver}")

if not spark.catalog.tableExists(tabela_silver):
    df_vazio_com_schema = limpar_vendas(spark.table(tabela_bronze).limit(0))
    df_vazio_com_schema.write.format("delta").saveAsTable(tabela_silver)
    print(f"Tabela Silver criada: {tabela_silver}")

# COMMAND ----------

# MAGIC %md ## Upsert (MERGE) por micro-lote


# COMMAND ----------

def upsert_para_silver(micro_df, id_lote: int) -> None:
    df_limpo = limpar_vendas(micro_df)
    if df_limpo.rdd.isEmpty():
        return

    delta_silver = DeltaTable.forName(spark, tabela_silver)
    (
        delta_silver.alias("destino")
        .merge(df_limpo.alias("novos"), "destino.pedido_id = novos.pedido_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"[lote {id_lote}] {df_limpo.count()} pedidos processados no MERGE.")


# COMMAND ----------

(
    spark.readStream.table(tabela_bronze)
    .writeStream.foreachBatch(upsert_para_silver)
    .option("checkpointLocation", f"{checkpoint_path}/_silver_checkpoint")
    .trigger(availableNow=True)
    .start()
    .awaitTermination()
)

print(f"Camada Silver atualizada: {tabela_silver}")
display(spark.table(tabela_silver).orderBy("data_pedido"))
