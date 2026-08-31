"""
Gera 3 arquivos JSON simulando exportações diárias de um sistema
transacional (ex: extrações do SAP) caindo em uma pasta de "landing zone" —
o cenário clássico que o Auto Loader do Databricks foi feito para resolver.

Uso:
    python gerar_landing.py
"""
from __future__ import annotations

import json
import random
from pathlib import Path

random.seed(7)

SAIDA = Path(__file__).resolve().parent / "landing"

CLIENTES = [(1, 3, "SC"), (2, 7, "SP"), (3, 2, "PR"), (4, 9, "RJ"), (5, 4, "MG")]
PRODUTOS = [(101, "Eletrônicos"), (102, "Móveis"), (103, "Decoração"), (104, "Acessórios")]

DIAS = ["2026-08-29", "2026-08-30", "2026-08-31"]


def gerar_dia(data: str, pedido_id_inicial: int, n: int) -> list[dict]:
    linhas = []
    for i in range(n):
        cliente_id, _, uf = random.choice(CLIENTES)
        produto_id, categoria = random.choice(PRODUTOS)
        linhas.append(
            {
                "pedido_id": pedido_id_inicial + i,
                "data_pedido": data,
                "cliente_id": cliente_id,
                "cliente_uf": uf,
                "produto_id": produto_id,
                "categoria": categoria,
                "quantidade": random.randint(1, 4),
                "valor_unitario": round(random.uniform(29.9, 3200.0), 2),
            }
        )
    return linhas


def main() -> None:
    SAIDA.mkdir(parents=True, exist_ok=True)
    proximo_id = 1
    for data in DIAS:
        n = random.randint(15, 25)
        linhas = gerar_dia(data, proximo_id, n)
        proximo_id += n
        arquivo = SAIDA / f"vendas_{data}.json"
        with open(arquivo, "w", encoding="utf-8") as f:
            for linha in linhas:
                f.write(json.dumps(linha, ensure_ascii=False) + "\n")
        print(f"{len(linhas)} pedidos gerados em {arquivo.name}")


if __name__ == "__main__":
    main()
