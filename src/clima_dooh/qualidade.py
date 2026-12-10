"""As três regras de qualidade de dados da camada Silver.

Cada regra é uma expressão SQL booleana avaliada linha a linha sobre o DataFrame
já tipado da Silver (colunas em português). A mesma expressão é usada:

- no notebook ``03_silver_clima`` via ``F.expr`` (Spark SQL);
- nos testes locais via DuckDB, que aceita a mesma sintaxe.

Um registro é **aprovado** quando passa nas três regras; caso contrário vai para
a tabela de rejeitados com a indicação de qual regra falhou.

Escolha das regras (decisão do projeto, uma por dimensão clássica de qualidade):

1. Completude  - campos obrigatórios presentes e horário convertível.
2. Validade    - valores dentro de faixas físicas plausíveis.
3. Unicidade   - no máximo um registro por cidade e horário local.
"""

from dataclasses import dataclass

# Faixas físicas plausíveis para as 12 cidades brasileiras analisadas.
# Os recordes históricos oficiais do Brasil ficam entre cerca de -14 °C e 45 °C;
# a faixa abaixo tem folga para não rejeitar extremos reais.
TEMPERATURA_MIN_C = -20.0
TEMPERATURA_MAX_C = 50.0
# Precipitação horária: não pode ser negativa; 200 mm/h está muito acima de qualquer
# registro horário observado no país e serve só para barrar valores corrompidos.
PRECIPITACAO_MIN_MM = 0.0
PRECIPITACAO_MAX_MM = 200.0

# Chave natural da Silver.
CHAVE_SILVER = ("cidade_codigo", "data_hora_local")


@dataclass(frozen=True)
class RegraQualidade:
    """Definição de uma regra de qualidade."""

    codigo: str
    dimensao: str
    descricao: str
    expressao_sql: str


REGRAS: tuple[RegraQualidade, ...] = (
    RegraQualidade(
        codigo="dq01_completude",
        dimensao="Completude",
        descricao=(
            "cidade_codigo, data_hora_local, temperatura_c e precipitacao_mm "
            "não podem ser nulos (data_hora_local nulo indica horário não convertível)."
        ),
        expressao_sql=(
            "cidade_codigo IS NOT NULL AND cidade_codigo <> '' "
            "AND data_hora_local IS NOT NULL "
            "AND temperatura_c IS NOT NULL "
            "AND precipitacao_mm IS NOT NULL"
        ),
    ),
    RegraQualidade(
        codigo="dq02_validade_faixa",
        dimensao="Validade",
        descricao=(
            f"temperatura_c entre {TEMPERATURA_MIN_C} e {TEMPERATURA_MAX_C} °C e "
            f"precipitacao_mm entre {PRECIPITACAO_MIN_MM} e {PRECIPITACAO_MAX_MM} mm."
        ),
        expressao_sql=(
            f"coalesce(temperatura_c BETWEEN {TEMPERATURA_MIN_C} AND {TEMPERATURA_MAX_C}, false) "
            f"AND coalesce(precipitacao_mm BETWEEN {PRECIPITACAO_MIN_MM} AND {PRECIPITACAO_MAX_MM}, false)"
        ),
    ),
    RegraQualidade(
        codigo="dq03_unicidade",
        dimensao="Unicidade",
        descricao=(
            "Apenas um registro por (cidade_codigo, data_hora_local); em caso de repetição, "
            "mantém o de ingestão mais antiga na Bronze e reprova os demais."
        ),
        expressao_sql=(
            "row_number() OVER (PARTITION BY cidade_codigo, data_hora_local "
            "ORDER BY bronze_ingest_timestamp, bronze_source_file) = 1"
        ),
    ),
)

assert len(REGRAS) == 3, "A Silver deve ter exatamente três regras de qualidade."
