"""Testes estruturais: notebooks, Job/Asset Bundle, configuração e segurança do repositório."""

import ast
import re
import subprocess

import pytest
import yaml

from clima_dooh.config import CIDADES, DIAS_SEMANA
from conftest import NOTEBOOKS, RAIZ, ler

NOTEBOOKS_PY = sorted(NOTEBOOKS.glob("*.py"))
JOB = yaml.safe_load(ler(RAIZ / "resources" / "clima_dooh_job.yml"))["resources"]["jobs"]["clima_dooh_pipeline"]
BUNDLE = yaml.safe_load(ler(RAIZ / "databricks.yml"))


@pytest.mark.parametrize("nb", NOTEBOOKS_PY, ids=lambda p: p.name)
def test_notebook_python_valido(nb):
    src = ler(nb)
    assert src.startswith("# Databricks notebook source")
    ast.parse(src)


def test_notebook_sql_tem_cabecalho():
    assert ler(NOTEBOOKS / "04_gold_clima.sql").startswith("-- Databricks notebook source")


def test_cidades_iguais_as_da_extracao():
    """As 12 cidades do config coincidem com as extraídas pelo notebook 01."""
    extracao = ler(NOTEBOOKS / "01_extract_clima.py")
    bloco = extracao[extracao.index("CIDADES = {"):]
    codigos = re.findall(r'^    "(\w+)": \{', bloco, re.M)
    assert set(codigos) == set(CIDADES)
    assert len(CIDADES) == 12


def test_dias_da_semana_iso():
    assert list(DIAS_SEMANA) == [1, 2, 3, 4, 5, 6, 7]
    assert DIAS_SEMANA[1] == "Segunda-feira" and DIAS_SEMANA[7] == "Domingo"


def test_job_ordem_bronze_silver_gold_validacao():
    tarefas = {t["task_key"]: t for t in JOB["tasks"]}
    assert list(tarefas) == ["bronze_autoloader", "silver", "gold", "validacao"]
    assert "depends_on" not in tarefas["bronze_autoloader"]
    assert tarefas["silver"]["depends_on"] == [{"task_key": "bronze_autoloader"}]
    assert tarefas["gold"]["depends_on"] == [{"task_key": "silver"}]
    assert tarefas["validacao"]["depends_on"] == [{"task_key": "gold"}]


def test_job_nao_executa_extracao_da_api():
    caminhos = [t["notebook_task"]["notebook_path"] for t in JOB["tasks"]]
    assert not any("01_extract" in c for c in caminhos)


def test_job_aponta_para_notebooks_existentes():
    for tarefa in JOB["tasks"]:
        caminho = (RAIZ / "resources" / tarefa["notebook_task"]["notebook_path"]).resolve()
        assert caminho.exists(), caminho


def test_job_serverless_sem_cluster():
    assert "job_clusters" not in JOB
    for tarefa in JOB["tasks"]:
        assert "new_cluster" not in tarefa and "existing_cluster_id" not in tarefa


def test_job_parametrizado_com_variaveis_do_bundle():
    parametros = {p["name"]: p["default"] for p in JOB["parameters"]}
    assert set(parametros) == {"catalogo", "landing_path", "checkpoint_path", "modo_ingestao"}
    for nome, valor in parametros.items():
        assert valor == f"${{var.{nome}}}"
        assert nome in BUNDLE["variables"]
    assert BUNDLE["variables"]["modo_ingestao"]["default"] == "autoloader"


def test_bundle_sem_host_ou_token_versionado():
    texto = ler(RAIZ / "databricks.yml")
    assert "cloud.databricks.com" not in texto
    assert not re.search(r"token\s*:", texto, re.I)


def test_repositorio_sem_credenciais():
    """Nenhum arquivo versionável contém tokens Databricks ou o arquivo de configuração da CLI."""
    arquivos = subprocess.run(
        ["git", "ls-files", "--cached", "--others", "--exclude-standard"],
        cwd=RAIZ, capture_output=True, text=True, check=True,
    ).stdout.split()
    assert ".databrickscfg" not in arquivos
    padrao = re.compile(r"dapi[0-9a-f]{32}|DATABRICKS_TOKEN\s*=\s*\S+")
    for nome in arquivos:
        caminho = RAIZ / nome
        if caminho.suffix in {".py", ".sql", ".yml", ".yaml", ".md", ".toml", ".json", ".txt"}:
            assert not padrao.search(caminho.read_text(encoding="utf-8", errors="ignore")), nome
