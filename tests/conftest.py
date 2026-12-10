"""Fixtures compartilhadas dos testes locais."""

import json
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
NOTEBOOKS = RAIZ / "notebooks"
FIXTURES = Path(__file__).resolve().parent / "fixtures"


@pytest.fixture(scope="session")
def raiz() -> Path:
    return RAIZ


@pytest.fixture(scope="session")
def notebooks() -> Path:
    return NOTEBOOKS


@pytest.fixture(scope="session")
def json_landing() -> dict:
    """Arquivo real da Landing: São Paulo, janeiro de 2021 (744 horas)."""
    return json.loads((FIXTURES / "open_meteo_sao_paulo_2021-01.json").read_text(encoding="utf-8"))


def ler(caminho: Path) -> str:
    return caminho.read_text(encoding="utf-8")
