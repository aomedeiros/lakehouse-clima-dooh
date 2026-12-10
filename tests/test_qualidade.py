"""Testes das três regras de qualidade da Silver.

As expressões SQL de src/clima_dooh/qualidade.py são executadas no DuckDB, que aceita a
mesma sintaxe usada pelo Spark SQL no notebook 03_silver_clima.
"""

from datetime import datetime

import duckdb
import pytest

from clima_dooh.qualidade import REGRAS

COLUNAS = (
    "id INTEGER, cidade_codigo VARCHAR, data_hora_local TIMESTAMP, temperatura_c DOUBLE, "
    "precipitacao_mm DOUBLE, bronze_ingest_timestamp TIMESTAMP, bronze_source_file VARCHAR"
)
T0 = datetime(2026, 1, 1, 10, 0)
T1 = datetime(2026, 1, 2, 10, 0)

CASOS = [
    # id, cidade, horário, temp, precip, ingestão, arquivo
    (1, "recife", datetime(2021, 1, 1, 0), 26.4, 0.0, T0, "a.json"),     # válido
    (2, "recife", datetime(2021, 1, 1, 1), None, 0.0, T0, "a.json"),     # temperatura nula
    (3, None, datetime(2021, 1, 1, 2), 25.0, 0.0, T0, "a.json"),         # cidade nula
    (4, "recife", None, 25.0, 0.0, T0, "a.json"),                        # horário não convertível
    (5, "recife", datetime(2021, 1, 1, 3), 61.0, 0.0, T0, "a.json"),     # temperatura impossível
    (6, "recife", datetime(2021, 1, 1, 4), 25.0, -0.1, T0, "a.json"),    # precipitação negativa
    (7, "recife", datetime(2021, 1, 1, 5), 25.0, 250.0, T0, "a.json"),   # precipitação absurda
    (8, "recife", datetime(2021, 1, 1, 6), 25.0, 1.2, T0, "a.json"),     # original
    (9, "recife", datetime(2021, 1, 1, 6), 25.0, 1.2, T1, "b.json"),     # duplicata ingerida depois
    (10, "", datetime(2021, 1, 1, 7), 25.0, 0.0, T0, "a.json"),          # cidade vazia
    (11, "manaus", datetime(2021, 1, 1, 0), -20.0, 200.0, T0, "c.json"), # limites inclusivos
]


@pytest.fixture(scope="module")
def avaliado():
    con = duckdb.connect()
    con.execute(f"CREATE TABLE silver ({COLUNAS})")
    con.executemany("INSERT INTO silver VALUES (?, ?, ?, ?, ?, ?, ?)", CASOS)
    colunas_regra = ", ".join(f"coalesce({r.expressao_sql}, false) AS {r.codigo}" for r in REGRAS)
    linhas = con.execute(f"SELECT id, {colunas_regra} FROM silver ORDER BY id").fetchall()
    return {linha[0]: dict(zip([r.codigo for r in REGRAS], linha[1:])) for linha in linhas}


def test_exatamente_tres_regras():
    assert len(REGRAS) == 3
    assert len({r.codigo for r in REGRAS}) == 3
    assert {r.dimensao for r in REGRAS} == {"Completude", "Validade", "Unicidade"}


def test_registro_valido_passa_em_todas(avaliado):
    assert all(avaliado[1].values())
    assert all(avaliado[11].values()), "limites das faixas são inclusivos"


@pytest.mark.parametrize("id_", [2, 3, 4, 10])
def test_completude_reprova_campos_ausentes(avaliado, id_):
    assert avaliado[id_]["dq01_completude"] is False


@pytest.mark.parametrize("id_", [5, 6, 7])
def test_validade_reprova_fora_da_faixa(avaliado, id_):
    assert avaliado[id_]["dq02_validade_faixa"] is False
    assert avaliado[id_]["dq01_completude"] is True


def test_validade_reprova_nulo_em_vez_de_aprovar(avaliado):
    """BETWEEN com NULL resultaria em NULL; a regra converte para reprovado."""
    assert avaliado[2]["dq02_validade_faixa"] is False


def test_unicidade_mantem_ingestao_mais_antiga(avaliado):
    assert avaliado[8]["dq03_unicidade"] is True
    assert avaliado[9]["dq03_unicidade"] is False


def test_quantidade_aprovados_e_reprovados(avaliado):
    aprovados = [i for i, r in avaliado.items() if all(r.values())]
    assert sorted(aprovados) == [1, 8, 11]
    assert len(avaliado) - len(aprovados) == 8
