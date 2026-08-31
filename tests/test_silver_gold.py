import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from pyspark.sql import Row, SparkSession  # noqa: E402

from transformations.silver_gold import agregar_vendas_gold, limpar_vendas  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    spark = SparkSession.builder.appName("test-silver-gold").master("local[1]").getOrCreate()
    yield spark
    spark.stop()


@pytest.fixture
def df_bronze_exemplo(spark):
    dados = [
        Row(pedido_id=1, data_pedido="2026-08-29", cliente_uf="SC", quantidade=2, valor_unitario=100.0, data_ingestao="2026-08-29T10:00:00"),
        Row(pedido_id=1, data_pedido="2026-08-29", cliente_uf="SC", quantidade=2, valor_unitario=100.0, data_ingestao="2026-08-29T18:00:00"),  # reenvio mais recente
        Row(pedido_id=2, data_pedido="2026-08-29", cliente_uf="SP", quantidade=-1, valor_unitario=50.0, data_ingestao="2026-08-29T10:00:00"),  # inválido
        Row(pedido_id=3, data_pedido="2026-08-30", cliente_uf="SC", quantidade=1, valor_unitario=300.0, data_ingestao="2026-08-30T10:00:00"),
    ]
    return spark.createDataFrame(dados)


def test_descarta_quantidade_invalida(df_bronze_exemplo):
    df_silver = limpar_vendas(df_bronze_exemplo)
    assert df_silver.filter(df_silver.quantidade <= 0).count() == 0


def test_deduplica_mantendo_mais_recente(df_bronze_exemplo):
    df_silver = limpar_vendas(df_bronze_exemplo)
    assert df_silver.filter(df_silver.pedido_id == 1).count() == 1
    linha = df_silver.filter(df_silver.pedido_id == 1).collect()[0]
    assert linha.data_ingestao == "2026-08-29T18:00:00"


def test_calcula_valor_total(df_bronze_exemplo):
    df_silver = limpar_vendas(df_bronze_exemplo)
    linha = df_silver.filter(df_silver.pedido_id == 3).collect()[0]
    assert linha.valor_total == 300.0


def test_agregacao_gold(df_bronze_exemplo):
    df_silver = limpar_vendas(df_bronze_exemplo)
    df_gold = agregar_vendas_gold(df_silver)
    assert df_gold.count() == 2  # dois dias distintos
    linha_29 = df_gold.filter(df_gold.data_pedido == "2026-08-29").collect()[0]
    assert linha_29.qtd_pedidos == 1
    assert linha_29.valor_total_vendido == 200.0
