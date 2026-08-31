# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — Métricas diárias de vendas por UF
# MAGIC
# MAGIC Agrega a camada Silver em uma tabela pronta para consumo direto por uma
# MAGIC ferramenta de BI (Power BI, por exemplo): pedidos, itens vendidos, valor
# MAGIC total e ticket médio, por dia e por UF.

# COMMAND ----------

import sys

sys.path.append("/Workspace/Repos/pipeline-databricks-lakehouse/src")
sys.path.append("../../src")

from transformations.catalog import nome_tabela  # noqa: E402
from transformations.silver_gold import agregar_vendas_gold  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("catalog", "", "Catálogo do Unity Catalog (opcional)")
catalog = dbutils.widgets.get("catalog") or None

tabela_silver = nome_tabela("silver", "vendas", catalog)
tabela_gold = nome_tabela("gold", "vendas_diarias_uf", catalog)
schema_gold = tabela_gold.rsplit(".", 1)[0]

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema_gold}")

df_silver = spark.table(tabela_silver)
df_gold = agregar_vendas_gold(df_silver)

(df_gold.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(tabela_gold))

print(f"Camada Gold atualizada: {tabela_gold}")
display(spark.table(tabela_gold))
