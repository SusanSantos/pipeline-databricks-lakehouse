# Arquitetura — Pipeline Lakehouse no Databricks

## Visão geral

```
Landing zone (arquivos JSON, ex: extração diária do SAP)
        |
        v  Auto Loader (cloudFiles, incremental)
   +---------+
   | BRONZE  |  dados brutos + metadados de ingestão
   +---------+
        |
        v  readStream + foreachBatch + MERGE (upsert)
   +---------+
   | SILVER  |  limpo, tipado, deduplicado por pedido_id
   +---------+
        |
        v  agregação batch
   +---------+
   |  GOLD   |  métricas diárias por UF, prontas para BI
   +---------+
```

Orquestrado como um **Job** do Databricks (3 tarefas encadeadas: bronze →
silver → gold), definido como código com **Databricks Asset Bundles**
(`databricks.yml` + `resources/pipeline_job.yml`) — a forma moderna de
versionar e implantar pipelines Databricks via CI/CD, em vez de configurar
o Job manualmente pela UI.

## Por que Auto Loader (e não um `spark.read` comum)?

Em um cenário real de landing zone (por exemplo, extrações diárias de um
ERP como o SAP caindo em uma pasta), um `spark.read` batch simples precisa
reler a pasta inteira a cada execução para descobrir o que é novo. O
**Auto Loader** (`cloudFiles`) resolve isso:

- Mantém um checkpoint de quais arquivos já foram processados
- Processa apenas os arquivos novos a cada execução
- Infere e evolui o schema automaticamente
- Escala para milhões de arquivos sem listar o diretório inteiro toda vez

O trigger `availableNow=True` faz o stream processar tudo que estiver
disponível e encerrar sozinho — ideal para rodar como uma tarefa agendada
(job), sem manter um cluster de streaming ligado 24 horas por dia.

## Por que MERGE (upsert) na Silver?

Sistemas de origem frequentemente reenviam um registro corrigido (ex: um
pedido que teve o valor ajustado). Um `INSERT` simples duplicaria esse
pedido; um `OVERWRITE` completo reprocessaria a tabela inteira. O padrão
`readStream` + `foreachBatch` + `MERGE` aplicado aqui atualiza só o que
mudou, mantendo a Silver como uma "verdade atual" por `pedido_id`.

## Unity Catalog vs. hive_metastore

O projeto foi desenhado para funcionar dos dois jeitos, através da função
`nome_tabela()` em `src/transformations/catalog.py`:

- Com um **catálogo do Unity Catalog** informado (parâmetro `catalog`):
  tabelas nomeadas como `catalogo.camada.tabela` (padrão de 3 níveis)
- **Sem catálogo** (padrão): tabelas nomeadas como `hive_metastore.camada.tabela`
  — compatível com o **Databricks Community Edition**, que não suporta
  Unity Catalog

Isso evita reescrever o pipeline quando a empresa migra de um metastore
legado para o Unity Catalog — só muda o parâmetro.

## Databricks Asset Bundles (DABs)

`databricks.yml` e `resources/pipeline_job.yml` descrevem o Job (tarefas,
cluster, agendamento) como código-fonte versionado no Git, no lugar de
configurar tudo manualmente na UI do Databricks. É o padrão atual
recomendado pela Databricks para CI/CD de pipelines de dados.
