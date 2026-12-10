"""Testes da lógica da Bronze sobre um JSON real da Landing."""

import re

from conftest import NOTEBOOKS, ler

BRONZE = ler(NOTEBOOKS / "02_bronze_clima.py")

# Mesmas expressões usadas no notebook.
RE_CIDADE = re.compile(r"cidade=([^/]+)/")


def test_json_tem_chaves_do_schema_explicito(json_landing):
    """Todas as chaves de topo do JSON estão declaradas no SCHEMA_ORIGEM do notebook."""
    campos_schema = set(re.findall(r'StructField\("(\w+)"', BRONZE))
    assert set(json_landing) <= campos_schema
    assert set(json_landing["hourly"]) <= campos_schema
    assert set(json_landing["hourly_units"]) <= campos_schema


def test_arrays_horarios_tem_mesmo_tamanho(json_landing):
    h = json_landing["hourly"]
    assert len(h["time"]) == len(h["temperature_2m"]) == len(h["precipitation"]) == 31 * 24


def test_zip_preserva_correspondencia_posicional(json_landing):
    """Equivalente local do arrays_zip + explode: a linha i combina os valores do índice i."""
    h = json_landing["hourly"]
    linhas = list(zip(h["time"], h["temperature_2m"], h["precipitation"]))
    assert len(linhas) == 744
    for i in (0, 371, 743):
        assert linhas[i] == (h["time"][i], h["temperature_2m"][i], h["precipitation"][i])
    assert linhas[0][0] == "2021-01-01T00:00"
    assert linhas[-1][0] == "2021-01-31T23:00"


def test_extracao_da_cidade_pelo_caminho():
    for caminho in (
        "dbfs:/Volumes/clima_dooh/bronze/landing/cidade=sao_paulo/ano=2021/mes=01/open_meteo_sao_paulo_2021-01.json",
        "/Volumes/clima_dooh/bronze/landing/cidade=joao_pessoa/ano=2025/mes=12/open_meteo_joao_pessoa_2025-12.json",
    ):
        cidade = RE_CIDADE.search(caminho).group(1)
        assert caminho.endswith(f"open_meteo_{cidade}_" + caminho[-12:])
    assert RE_CIDADE.pattern in BRONZE.replace("\\\\", "\\")


def test_chave_natural_unica_no_arquivo(json_landing):
    """Sem horário de verão no período: cada horário local aparece uma única vez por cidade."""
    horarios = json_landing["hourly"]["time"]
    assert len(horarios) == len(set(horarios))


def test_bronze_usa_colunas_de_controle_e_metadata():
    for coluna in ("source_file", "ingest_timestamp", "source_file_modification_time", "_rescued_data"):
        assert coluna in BRONZE
    assert "_metadata.file_path" in BRONZE


def test_bronze_idempotente_com_merge_insert_only():
    assert "whenNotMatchedInsertAll" in BRONZE
    assert "whenMatchedUpdate" not in BRONZE
    assert 'CHAVE_NATURAL = ["cidade", "hourly_time"]' in BRONZE


def test_auto_loader_compativel_com_serverless():
    assert '.format("cloudFiles")' in BRONZE
    assert "availableNow=True" in BRONZE
    assert "processingTime" not in BRONZE  # trigger não suportado em serverless
    assert "checkpointLocation" in BRONZE
