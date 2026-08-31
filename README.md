# Pipeline Lakehouse no Databricks — Auto Loader + MERGE + Asset Bundles

Pipeline de engenharia de dados construído com **recursos nativos do
Databricks** (não apenas PySpark genérico): ingestão incremental com
**Auto Loader**, upsert transacional com **MERGE em Delta Lake**, nomes de
tabela compatíveis com **Unity Catalog**, e implantação como código com
**Databricks Asset Bundles (DABs)**.

Cenário simulado: uma landing zone recebe extrações diárias de um sistema
de origem (ex: um ERP como o SAP) em arquivos JSON, que o pipeline processa
incrementalmente até uma tabela Gold pronta para BI.

## Por que este projeto

Os outros projetos do portfólio (pipeline medalhão local com PySpark+Delta,
Airflow, dbt) mostram fundamentos que funcionam em qualquer motor Spark.
Este projeto mostra especificamente **recursos exclusivos da plataforma
Databricks**, que aparecem com frequência em vagas e entrevistas de
Engenharia de Dados:

- **Auto Loader** (`cloudFiles`) — ingestão incremental de arquivos
- **Structured Streaming + `foreachBatch` + `MERGE`** — o padrão canônico
  de upsert incremental em Delta Lake
- **Unity Catalog** — nomenclatura de tabelas em 3 níveis (catalog.schema.tabela)
- **Databricks Asset Bundles** — implantação de Jobs como código (CI/CD)
- **Notebooks Databricks** (formato `.py` com células `# COMMAND ----------`)

## Estrutura do projeto

```
pipeline-databricks-lakehouse/
├── README.md
├── databricks.yml                     # Databricks Asset Bundle (config raiz)
├── resources/
│   └── pipeline_job.yml               # definição do Job (3 tarefas encadeadas)
├── src/
│   ├── notebooks/
│   │   ├── 01_bronze_autoloader.py    # Auto Loader -> tabela Bronze
│   │   ├── 02_silver_merge.py         # streaming + foreachBatch + MERGE -> Silver
│   │   └── 03_gold_agg.py             # agregação -> Gold
│   └── transformations/
│       ├── catalog.py                 # nome_tabela(): Unity Catalog ou hive_metastore
│       └── silver_gold.py             # regras de negócio (testáveis sem Databricks)
├── data/sample/
│   ├── gerar_landing.py               # gera os arquivos de exemplo abaixo
│   └── landing/                       # 3 dias de pedidos de exemplo (JSON)
├── tests/
│   ├── test_catalog.py
│   └── test_silver_gold.py
└── docs/
    └── arquitetura.md
```

## O que já foi testado (e como)

A lógica de negócio (`src/transformations/`) foi isolada em funções puras
justamente para poder ser testada com PySpark local, sem precisar de um
workspace Databricks — os 7 testes em `tests/` passam com
`pytest`. O que **não** dá para testar fora do Databricks (e por isso não
foi validado neste ambiente) são as partes específicas da plataforma:
Auto Loader (`cloudFiles`), `dbutils`, e o deploy via Asset Bundles — elas
seguem exatamente os padrões documentados pela Databricks, mas precisam de
um workspace real para rodar de ponta a ponta.

## Como rodar — duas opções

### Opção A: Databricks Community Edition (gratuita, mais simples)

A Community Edition ([community.cloud.databricks.com](https://community.cloud.databricks.com))
**não suporta Unity Catalog nem Jobs via Asset Bundles**, mas roda os
notebooks manualmente sem problema:

1. Crie uma conta gratuita e um cluster (single-node já serve).
2. Faça upload dos 3 arquivos de `data/sample/landing/` para um volume do
   DBFS (ex: `/FileStore/landing/vendas/`) pela UI (Data → Add Data).
3. Importe os 3 notebooks de `src/notebooks/` (Workspace → Import), e
   também `src/transformations/catalog.py` e `src/transformations/silver_gold.py`
   como arquivos do workspace (ou clone o repositório inteiro via **Repos**,
   que já reconhece a estrutura de pastas).
4. Ajuste os widgets de cada notebook: `landing_path` para o caminho do
   DBFS usado no passo 2, e deixe `catalog` **em branco** (usa
   `hive_metastore` automaticamente).
5. Rode os notebooks na ordem: `01_bronze_autoloader` → `02_silver_merge` →
   `03_gold_agg`.

### Opção B: Workspace completo (AWS/Azure/GCP, com Unity Catalog)

Com um workspace completo (trial gratuito de 14 dias em qualquer nuvem) dá
para usar o fluxo completo de CI/CD com Databricks Asset Bundles:

```bash
# 1. Instalar o Databricks CLI
pip install databricks-cli

# 2. Autenticar
databricks auth login --host https://SEU-WORKSPACE.cloud.databricks.com

# 3. Validar o bundle
databricks bundle validate

# 4. Implantar (cria o Job no workspace)
databricks bundle deploy -t dev

# 5. Rodar o pipeline
databricks bundle run pipeline_vendas_lakehouse -t dev
```

Antes de implantar, edite `databricks.yml` com a URL real do seu workspace
e, em `resources/pipeline_job.yml`, ajuste `landing_path`/`checkpoint_path`
para um **Volume do Unity Catalog** (ex: `/Volumes/catalogo/landing/vendas`)
e informe o `catalog` desejado.

## Rodando os testes (lógica de negócio, sem Databricks)

```bash
python -m venv .venv
.venv\Scripts\activate        # Windows
pip install pyspark==3.5.1 delta-spark==3.2.0 pytest
pytest tests/
```

## Possíveis evoluções (ideias para o portfólio)

- Trocar os notebooks por **Delta Live Tables (DLT)** declarativo (precisa
  de workspace completo, não disponível na Community Edition)
- Adicionar expectativas de qualidade de dados (`dlt.expect` ou Great Expectations)
- Publicar a Gold em um Genie Space ou dashboard nativo do Databricks
- Adicionar testes de integração rodando de fato em um workspace via CI
  (GitHub Actions + Databricks CLI)
