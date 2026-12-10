"""Testes do SQL da Gold.

O SELECT do CREATE OR REPLACE TABLE é extraído do notebook 04_gold_clima.sql e executado no DuckDB
sobre uma Silver sintética com valores conhecidos, para conferir cada métrica.
"""

import re
from datetime import date

import duckdb
import pytest

from clima_dooh.config import FAIXAS_CHUVA_RELEVANTE_PCT, FAIXAS_TEMPERATURA_C, LIMIAR_CHUVA_RELEVANTE_MM
from conftest import NOTEBOOKS, ler

GOLD_SQL = ler(NOTEBOOKS / "04_gold_clima.sql")


def select_da_gold() -> str:
    """Extrai o SELECT do CTAS e adapta as poucas diferenças de dialeto Spark -> DuckDB."""
    sem_comentarios = re.sub(r"--[^\n]*", "", GOLD_SQL)  # remove comentários antes de procurar o ';'
    corpo = re.search(r"CREATE OR REPLACE TABLE gold\.clima_indicadores.*?\nAS\n(.*?);", sem_comentarios, re.S).group(1)
    # TIMESTAMP sem fuso: evita depender da base tzdata do sistema (ausente no Python do Windows).
    return corpo.replace("current_timestamp()", "CAST(current_timestamp AS TIMESTAMP)")


def test_comentarios_sql_sem_ponto_e_virgula():
    """';' dentro de comentário pode quebrar a separação de statements do notebook SQL."""
    for linha in GOLD_SQL.splitlines():
        if linha.lstrip().startswith("--") and "MAGIC" not in linha:
            assert ";" not in linha, linha


@pytest.fixture(scope="module")
def gold():
    con = duckdb.connect()
    con.execute("CREATE SCHEMA silver")
    con.execute(
        "CREATE TABLE silver.clima_horaria (cidade_codigo VARCHAR, cidade_nome VARCHAR, uf VARCHAR, "
        "dia_semana_num INTEGER, dia_semana_nome VARCHAR, hora INTEGER, temperatura_c DOUBLE, "
        "precipitacao_mm DOUBLE, data DATE)"
    )
    linhas = [
        # Recife, segunda 18h: 4 observações, 2 com chuva (uma relevante)
        ("recife", "Recife", "PE", 1, "Segunda-feira", 18, 26.0, 0.0, date(2021, 1, 4)),
        ("recife", "Recife", "PE", 1, "Segunda-feira", 18, 28.0, 0.2, date(2021, 1, 11)),
        ("recife", "Recife", "PE", 1, "Segunda-feira", 18, 27.0, 3.0, date(2021, 1, 18)),
        ("recife", "Recife", "PE", 1, "Segunda-feira", 18, 25.0, 0.0, date(2021, 1, 25)),
        # Porto Alegre, domingo 6h: frio e seco
        ("porto_alegre", "Porto Alegre", "RS", 7, "Domingo", 6, 8.0, 0.0, date(2021, 7, 4)),
        ("porto_alegre", "Porto Alegre", "RS", 7, "Domingo", 6, 10.0, 0.0, date(2021, 7, 11)),
    ]
    con.executemany("INSERT INTO silver.clima_horaria VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", linhas)
    cur = con.execute(select_da_gold())
    colunas = [d[0] for d in cur.description]
    return {(r[0], r[3], r[5]): dict(zip(colunas, r)) for r in cur.fetchall()}


def test_granularidade_cidade_dia_hora(gold):
    assert set(gold) == {("recife", 1, 18), ("porto_alegre", 7, 6)}


def test_metricas_de_temperatura(gold):
    r = gold[("recife", 1, 18)]
    assert r["qtd_observacoes"] == 4
    assert r["temperatura_media_c"] == 26.5
    assert r["temperatura_min_c"] == 25.0
    assert r["temperatura_max_c"] == 28.0


def test_metricas_de_precipitacao(gold):
    r = gold[("recife", 1, 18)]
    assert r["precipitacao_acumulada_mm"] == 3.2
    assert r["precipitacao_media_mm"] == 0.8
    assert r["qtd_horas_com_chuva"] == 2
    assert r["frequencia_chuva_pct"] == 50.0
    assert r["intensidade_media_chuva_mm"] == 1.6  # média só das horas com chuva
    assert r["qtd_horas_chuva_relevante"] == 1
    assert r["frequencia_chuva_relevante_pct"] == 25.0


def test_classificacao_comercial(gold):
    recife, poa = gold[("recife", 1, 18)], gold[("porto_alegre", 7, 6)]
    assert (recife["faixa_temperatura"], recife["nivel_chuva"], recife["contexto_dooh_sugerido"]) == (
        "Quente", "Alto", "Chuva")
    assert (poa["faixa_temperatura"], poa["nivel_chuva"], poa["contexto_dooh_sugerido"]) == (
        "Frio", "Baixo", "Frio")
    assert poa["fim_de_semana"] is True and recife["fim_de_semana"] is False
    assert poa["frequencia_chuva_pct"] == 0.0
    assert poa["intensidade_media_chuva_mm"] is None


def test_limiares_do_sql_iguais_aos_da_configuracao():
    assert f"precipitacao_mm >= {LIMIAR_CHUVA_RELEVANTE_MM}" in GOLD_SQL
    for limite in FAIXAS_TEMPERATURA_C.values():
        assert f"temperatura_media_c < {limite:g}" in GOLD_SQL
    for limite in FAIXAS_CHUVA_RELEVANTE_PCT.values():
        assert f"frequencia_chuva_relevante_pct < {limite:g}" in GOLD_SQL


def test_gold_criada_em_sql_e_toda_coluna_documentada(gold):
    assert "CREATE OR REPLACE TABLE gold.clima_indicadores" in GOLD_SQL
    colunas = next(iter(gold.values())).keys()
    documentadas = set(re.findall(r"ALTER COLUMN (\w+) COMMENT", GOLD_SQL))
    assert set(colunas) == documentadas


def test_aviso_de_que_clima_nao_mede_audiencia():
    assert "não medem nem comprovam" in GOLD_SQL
