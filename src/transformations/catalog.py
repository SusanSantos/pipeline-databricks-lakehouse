"""
Helper para nomear tabelas de forma compatível com Unity Catalog (padrão de
3 níveis: catalog.schema.tabela) OU com o metastore legado (hive_metastore),
usado quando não há um catálogo do Unity Catalog disponível — por exemplo,
no Databricks Community Edition, que não suporta Unity Catalog.

Centralizar essa lógica evita espalhar `if catalog:` por todos os notebooks
e facilita a migração de um workspace sem Unity Catalog para um com Unity
Catalog no futuro (só muda o parâmetro `catalog`, o código não muda).
"""
from __future__ import annotations


def nome_tabela(camada: str, tabela: str, catalog: str | None = None) -> str:
    """Monta o nome completo (fully qualified) de uma tabela Delta.

    Args:
        camada: nome da camada/schema (ex: "bronze", "silver", "gold").
        tabela: nome da tabela (ex: "vendas").
        catalog: nome do catálogo do Unity Catalog. Se vazio/None, usa o
            metastore legado `hive_metastore` (compatível com Databricks
            Community Edition).

    Returns:
        Nome totalmente qualificado, ex: "meu_catalogo.bronze.vendas" ou
        "hive_metastore.bronze.vendas".
    """
    camada = camada.strip().lower()
    tabela = tabela.strip().lower()
    if catalog:
        return f"{catalog.strip().lower()}.{camada}.{tabela}"
    return f"hive_metastore.{camada}.{tabela}"
