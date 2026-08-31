import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from transformations.catalog import nome_tabela  # noqa: E402


def test_usa_hive_metastore_quando_sem_catalog():
    assert nome_tabela("bronze", "vendas") == "hive_metastore.bronze.vendas"


def test_usa_unity_catalog_quando_informado():
    assert nome_tabela("bronze", "vendas", catalog="meu_catalogo") == "meu_catalogo.bronze.vendas"


def test_normaliza_maiusculas():
    assert nome_tabela("BRONZE", "Vendas", catalog="Producao") == "producao.bronze.vendas"
