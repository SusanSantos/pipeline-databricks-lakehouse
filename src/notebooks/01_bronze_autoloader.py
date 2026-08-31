# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze — Ingestão incremental com Auto Loader
# MAGIC
# MAGIC Lê incrementalmente os arquivos JSON que chegam na *landing zone*
# MAGIC (simulando extrações diárias de um sistema de origem, ex: SAP) e grava
# MAGIC em uma tabela Delta Bronze, usando **Auto Loader** (`cloudFiles`).
# MAGIC
# MAGIC Por que Auto Loader em vez de um `spark.read` batch comum?
# MAGIC - Processa **só os arquivos novos** a cada execução (não reprocessa a
# MAGIC   landing zone inteira)
# MAGIC - Infere e evolui o schema automaticamente conforme novos campos chegam
# MAGIC - Escala para milhões de arquivos sem listar o diretório inteiro a cada vez
# MAGIC - Garante processamento exactly-once via checkpoint

# COMMAND ----------

import sys

sys.path.append("/Workspace/Repos/pipeline-databricks-lakehouse/src")
# Em execução local/CI, o caminho abaixo cobre o layout do repositório.
sys.path.append("../../src")

from pyspark.sql import functions as F  # noqa: E402

from transformations.catalog import nome_tabela  # noqa: E402

# COMMAND ----------

# MAGIC %md ## Parâmetros (widgets)
# MAGIC Deixe `catalog` em branco para usar `hive_metastore` (compatível com o
# MAGIC Databricks Community Edition, que não suporta Unity Catalog).

# COMMAND ----------

dbutils.widgets.text("landing_path", "/Volumes/main/landing/vendas", "Pasta de origem (landing zone)")
dbutils.widgets.text("checkpoint_path", "/Volumes/main/checkpoints/vendas", "Pasta de checkpoint")
dbutils.widgets.text("catalog", "", "Catálogo do Unity Catalog (opcional)")

landing_path = dbutils.widgets.get("landing_path")
checkpoint_path = dbutils.widgets.get("checkpoint_path")
catalog = dbutils.widgets.get("catalog") or None

tabela_bronze = nome_tabela("bronze", "vendas", catalog)
print(f"Gravando na tabela: {tabela_bronze}")

# COMMAND ----------

# MAGIC %md ## Leitura incremental com Auto Loader

# COMMAND ----------

df_raw = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{checkpoint_path}/_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .load(landing_path)
)

df_bronze = df_raw.withColumn("data_ingestao", F.current_timestamp()).withColumn(
    "arquivo_origem", F.col("_metadata.file_path")
)

# COMMAND ----------

# MAGIC %md ## Grava a camada Bronze
# MAGIC `trigger(availableNow=True)` processa tudo que estiver disponível agora e
# MAGIC encerra — ideal para rodar como uma tarefa agendada (job), em vez de
# MAGIC manter um cluster de streaming ligado 24/7.

# COMMAND ----------

(
    df_bronze.writeStream.format("delta")
    .option("checkpointLocation", f"{checkpoint_path}/_bronze_checkpoint")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(tabela_bronze)
)

print(f"Camada Bronze atualizada: {tabela_bronze}")
display(spark.table(tabela_bronze).orderBy(F.desc("data_ingestao")).limit(10))
