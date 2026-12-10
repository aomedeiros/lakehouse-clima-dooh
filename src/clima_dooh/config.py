"""Configurações de domínio do projeto (fonte única para notebooks e testes)."""

# Código da cidade (igual ao diretório cidade=<codigo> da Landing) -> nome e UF.
CIDADES: dict[str, dict[str, str]] = {
    "rio_de_janeiro": {"nome": "Rio de Janeiro", "uf": "RJ"},
    "belo_horizonte": {"nome": "Belo Horizonte", "uf": "MG"},
    "osasco": {"nome": "Osasco", "uf": "SP"},
    "jundiai": {"nome": "Jundiaí", "uf": "SP"},
    "sao_paulo": {"nome": "São Paulo", "uf": "SP"},
    "recife": {"nome": "Recife", "uf": "PE"},
    "salvador": {"nome": "Salvador", "uf": "BA"},
    "porto_alegre": {"nome": "Porto Alegre", "uf": "RS"},
    "joao_pessoa": {"nome": "João Pessoa", "uf": "PB"},
    "fortaleza": {"nome": "Fortaleza", "uf": "CE"},
    "belem": {"nome": "Belém", "uf": "PA"},
    "manaus": {"nome": "Manaus", "uf": "AM"},
}

# Dia da semana no padrão ISO-8601: 1 = segunda-feira ... 7 = domingo.
DIAS_SEMANA: dict[int, str] = {
    1: "Segunda-feira",
    2: "Terça-feira",
    3: "Quarta-feira",
    4: "Quinta-feira",
    5: "Sexta-feira",
    6: "Sábado",
    7: "Domingo",
}

# Período coberto pela extração (Landing).
PERIODO_INICIO = "2021-01-01"
PERIODO_FIM = "2025-12-31"

# Formato do campo hourly.time entregue pela Open-Meteo (horário local, sem offset).
FORMATO_HORARIO_ORIGEM = "yyyy-MM-dd'T'HH:mm"

# Uma hora é considerada "com precipitação" quando o acumulado é maior que este valor (mm).
# A Open-Meteo informa precipitação com resolução de 0,1 mm, logo > 0 equivale a >= 0,1 mm.
LIMIAR_HORA_COM_CHUVA_MM = 0.0

# Chuva "relevante" (perceptível na rua) para a classificação comercial da Gold: >= 1,0 mm na hora.
# Motivo: a reanálise da Open-Meteo registra muitas horas de garoa (0,1-0,4 mm); com "> 0" o litoral
# do Nordeste aparece com chuva em 40-48% das horas, o que não diferencia janelas para o negócio.
LIMIAR_CHUVA_RELEVANTE_MM = 1.0

# Faixas da classificação comercial da Gold (critérios do projeto, não exigências externas).
FAIXAS_TEMPERATURA_C = {"Frio": 18.0, "Ameno": 24.0, "Quente": 28.0}  # limite superior exclusivo
FAIXAS_CHUVA_RELEVANTE_PCT = {"Baixo": 3.0, "Moderado": 6.0}  # limite superior exclusivo; acima: Alto
