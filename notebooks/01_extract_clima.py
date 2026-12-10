# Databricks notebook source
# 1. Garantir a estrutura do projeto

spark.sql("""
    CREATE CATALOG IF NOT EXISTS clima_dooh
""")

spark.sql("""
    CREATE SCHEMA IF NOT EXISTS clima_dooh.bronze
""")

spark.sql("""
    CREATE SCHEMA IF NOT EXISTS clima_dooh.silver
""")

spark.sql("""
    CREATE SCHEMA IF NOT EXISTS clima_dooh.gold
""")

spark.sql("""
    CREATE VOLUME IF NOT EXISTS clima_dooh.bronze.landing
""")

print("Estrutura do projeto verificada com sucesso!")

# COMMAND ----------

# 2. Parâmetros da extração

API_URL = "https://archive-api.open-meteo.com/v1/archive"

DATA_INICIAL = "2021-01-01"
DATA_FINAL = "2025-12-31"

VOLUME_LANDING = "/Volumes/clima_dooh/bronze/landing"

VARIAVEIS_HORARIAS = "temperature_2m,precipitation"

CIDADES = {
    "rio_de_janeiro": {
        "nome": "Rio de Janeiro",
        "latitude": -22.9068,
        "longitude": -43.1729,
        "fuso": "America/Sao_Paulo"
    },
    "belo_horizonte": {
        "nome": "Belo Horizonte",
        "latitude": -19.9167,
        "longitude": -43.9345,
        "fuso": "America/Sao_Paulo"
    },
    "osasco": {
        "nome": "Osasco",
        "latitude": -23.5329,
        "longitude": -46.7917,
        "fuso": "America/Sao_Paulo"
    },
    "jundiai": {
        "nome": "Jundiaí",
        "latitude": -23.1857,
        "longitude": -46.8978,
        "fuso": "America/Sao_Paulo"
    },
    "sao_paulo": {
        "nome": "São Paulo",
        "latitude": -23.5505,
        "longitude": -46.6333,
        "fuso": "America/Sao_Paulo"
    },
    "recife": {
        "nome": "Recife",
        "latitude": -8.0476,
        "longitude": -34.8770,
        "fuso": "America/Sao_Paulo"
    },
    "salvador": {
        "nome": "Salvador",
        "latitude": -12.9777,
        "longitude": -38.5016,
        "fuso": "America/Sao_Paulo"
    },
    "porto_alegre": {
        "nome": "Porto Alegre",
        "latitude": -30.0346,
        "longitude": -51.2177,
        "fuso": "America/Sao_Paulo"
    },
    "joao_pessoa": {
        "nome": "João Pessoa",
        "latitude": -7.1195,
        "longitude": -34.8450,
        "fuso": "America/Sao_Paulo"
    },
    "fortaleza": {
        "nome": "Fortaleza",
        "latitude": -3.7172,
        "longitude": -38.5433,
        "fuso": "America/Sao_Paulo"
    },
    "belem": {
        "nome": "Belém",
        "latitude": -1.4558,
        "longitude": -48.4902,
        "fuso": "America/Sao_Paulo"
    },
    "manaus": {
        "nome": "Manaus",
        "latitude": -3.1190,
        "longitude": -60.0217,
        "fuso": "America/Manaus"
    }
}

print("Período:", DATA_INICIAL, "até", DATA_FINAL)
print("Total de cidades:", len(CIDADES))
print("Variáveis:", VARIAVEIS_HORARIAS)
print("Landing:", VOLUME_LANDING)

# COMMAND ----------

# 3. Teste piloto da extração

import requests

cidade = CIDADES["sao_paulo"]

params = {
    "latitude": cidade["latitude"],
    "longitude": cidade["longitude"],
    "start_date": "2021-01-01",
    "end_date": "2021-01-31",
    "hourly": VARIAVEIS_HORARIAS,
    "timezone": cidade["fuso"]
}

response = requests.get(
    API_URL,
    params=params,
    timeout=120
)

print("Status HTTP:", response.status_code)

response.raise_for_status()

dados = response.json()

print("Cidade:", cidade["nome"])
print("Primeiro horário:", dados["hourly"]["time"][0])
print("Último horário:", dados["hourly"]["time"][-1])
print("Total de registros:", len(dados["hourly"]["time"]))
print("Variáveis recebidas:", list(dados["hourly"].keys()))

# COMMAND ----------

# 4. Gravar JSON original na Landing

import json

caminho_diretorio = (
    f"{VOLUME_LANDING}/"
    "cidade=sao_paulo/"
    "ano=2021/"
    "mes=01"
)

nome_arquivo = "open_meteo_sao_paulo_2021-01.json"

caminho_arquivo = f"{caminho_diretorio}/{nome_arquivo}"

# Criar diretório
dbutils.fs.mkdirs(caminho_diretorio)

# Gravar resposta original da API
dbutils.fs.put(
    caminho_arquivo,
    response.text,
    overwrite=True
)

# Conferir arquivo gravado
arquivos = dbutils.fs.ls(caminho_diretorio)

for arquivo in arquivos:
    print("Arquivo:", arquivo.name)
    print("Tamanho:", arquivo.size, "bytes")
    print("Caminho:", arquivo.path)

# COMMAND ----------

# 5. Validar o JSON armazenado na Landing

conteudo = dbutils.fs.head(caminho_arquivo, 1000000)

json_landing = json.loads(conteudo)

horarios_landing = json_landing["hourly"]["time"]

print("JSON válido:", isinstance(json_landing, dict))
print("Cidade:", cidade["nome"])
print("Primeiro registro:", horarios_landing[0])
print("Último registro:", horarios_landing[-1])
print("Total de registros:", len(horarios_landing))
print(
    "Temperaturas:",
    len(json_landing["hourly"]["temperature_2m"])
)
print(
    "Precipitações:",
    len(json_landing["hourly"]["precipitation"])
)

# COMMAND ----------

# 6. Extração piloto de janeiro/2021 para as 12 cidades

import calendar

ano = 2021
mes = 1

data_inicio = f"{ano}-{mes:02d}-01"
ultimo_dia = calendar.monthrange(ano, mes)[1]
data_fim = f"{ano}-{mes:02d}-{ultimo_dia}"

for codigo, cidade in CIDADES.items():

    params = {
        "latitude": cidade["latitude"],
        "longitude": cidade["longitude"],
        "start_date": data_inicio,
        "end_date": data_fim,
        "hourly": VARIAVEIS_HORARIAS,
        "timezone": cidade["fuso"]
    }

    resposta = requests.get(
        API_URL,
        params=params,
        timeout=120
    )

    resposta.raise_for_status()

    dados = resposta.json()

    total = len(dados["hourly"]["time"])

    if total != 744:
        raise ValueError(
            f"Quantidade inesperada para {cidade['nome']}: {total}"
        )

    diretorio = (
        f"{VOLUME_LANDING}/"
        f"cidade={codigo}/"
        f"ano={ano}/"
        f"mes={mes:02d}"
    )

    dbutils.fs.mkdirs(diretorio)

    arquivo = (
        f"{diretorio}/"
        f"open_meteo_{codigo}_{ano}-{mes:02d}.json"
    )

    dbutils.fs.put(
        arquivo,
        resposta.text,
        overwrite=True
    )

    print(f"{cidade['nome']}: {total} registros | OK")

print("\nPiloto concluído para as 12 cidades.")

# COMMAND ----------

# 7. Conferência dos arquivos no Landing

for codigo in CIDADES:
    caminho = f"{VOLUME_LANDING}/cidade={codigo}/ano=2021/mes=01"
    arquivos = dbutils.fs.ls(caminho)

    print(f"{codigo}: {len(arquivos)} arquivo(s)")

# COMMAND ----------


# 8. Extração piloto de fevereiro/2021 para as 12 cidades

import calendar
import requests

ano = 2021
mes = 2

data_inicio = f"{ano}-{mes:02d}-01"
ultimo_dia = calendar.monthrange(ano, mes)[1]
data_fim = f"{ano}-{mes:02d}-{ultimo_dia}"

total_esperado = ultimo_dia * 24

print(f"Período: {data_inicio} até {data_fim}")
print(f"Registros esperados por cidade: {total_esperado}")
print("-" * 50)

for codigo, cidade in CIDADES.items():

    params = {
        "latitude": cidade["latitude"],
        "longitude": cidade["longitude"],
        "start_date": data_inicio,
        "end_date": data_fim,
        "hourly": VARIAVEIS_HORARIAS,
        "timezone": cidade["fuso"]
    }

    resposta = requests.get(
        API_URL,
        params=params,
        timeout=120
    )

    resposta.raise_for_status()

    dados = resposta.json()
    total = len(dados["hourly"]["time"])

    if total != total_esperado:
        raise ValueError(
            f"Quantidade inesperada para {cidade['nome']}: "
            f"{total} (esperado: {total_esperado})"
        )

    diretorio = (
        f"{VOLUME_LANDING}/"
        f"cidade={codigo}/"
        f"ano={ano}/"
        f"mes={mes:02d}"
    )

    dbutils.fs.mkdirs(diretorio)

    arquivo = (
        f"{diretorio}/"
        f"open_meteo_{codigo}_{ano}-{mes:02d}.json"
    )

    dbutils.fs.put(
        arquivo,
        resposta.text,
        overwrite=True
    )

    print(f"{cidade['nome']}: {total} registros | OK")

print("\nPiloto de fevereiro concluído para as 12 cidades.")


# COMMAND ----------


# 9. Extração piloto de fevereiro/2024 (ano bissexto)

ano = 2024
mes = 2

data_inicio = f"{ano}-{mes:02d}-01"
ultimo_dia = calendar.monthrange(ano, mes)[1]
data_fim = f"{ano}-{mes:02d}-{ultimo_dia}"

total_esperado = ultimo_dia * 24

print(f"Período: {data_inicio} até {data_fim}")
print(f"Registros esperados por cidade: {total_esperado}")
print("-" * 50)

for codigo, cidade in CIDADES.items():

    params = {
        "latitude": cidade["latitude"],
        "longitude": cidade["longitude"],
        "start_date": data_inicio,
        "end_date": data_fim,
        "hourly": VARIAVEIS_HORARIAS,
        "timezone": cidade["fuso"]
    }

    resposta = requests.get(
        API_URL,
        params=params,
        timeout=120
    )

    resposta.raise_for_status()

    dados = resposta.json()
    total = len(dados["hourly"]["time"])

    if total != total_esperado:
        raise ValueError(
            f"Quantidade inesperada para {cidade['nome']}: "
            f"{total} (esperado: {total_esperado})"
        )

    diretorio = (
        f"{VOLUME_LANDING}/"
        f"cidade={codigo}/"
        f"ano={ano}/"
        f"mes={mes:02d}"
    )

    dbutils.fs.mkdirs(diretorio)

    arquivo = (
        f"{diretorio}/"
        f"open_meteo_{codigo}_{ano}-{mes:02d}.json"
    )

    dbutils.fs.put(
        arquivo,
        resposta.text,
        overwrite=True
    )

    print(f"{cidade['nome']}: {total} registros | OK")

print("\nPiloto de fevereiro/2024 concluído para as 12 cidades.")


# COMMAND ----------


# 10. Extração completa: 2021 a 2025, 12 cidades

import time

total_arquivos = 0
total_registros = 0
total_erros = 0

for ano in range(2021, 2026):
    for mes in range(1, 13):

        data_inicio = f"{ano}-{mes:02d}-01"
        ultimo_dia = calendar.monthrange(ano, mes)[1]
        data_fim = f"{ano}-{mes:02d}-{ultimo_dia}"

        total_esperado = ultimo_dia * 24

        print(f"\nProcessando {ano}-{mes:02d}")

        for codigo, cidade in CIDADES.items():

            params = {
                "latitude": cidade["latitude"],
                "longitude": cidade["longitude"],
                "start_date": data_inicio,
                "end_date": data_fim,
                "hourly": VARIAVEIS_HORARIAS,
                "timezone": cidade["fuso"]
            }

            resposta = requests.get(
                API_URL,
                params=params,
                timeout=120
            )

            resposta.raise_for_status()

            dados = resposta.json()
            total = len(dados["hourly"]["time"])

            if total != total_esperado:
                raise ValueError(
                    f"Quantidade inesperada para {cidade['nome']} "
                    f"em {ano}-{mes:02d}: {total}. "
                    f"Esperado: {total_esperado}"
                )

            diretorio = (
                f"{VOLUME_LANDING}/"
                f"cidade={codigo}/"
                f"ano={ano}/"
                f"mes={mes:02d}"
            )

            dbutils.fs.mkdirs(diretorio)

            arquivo = (
                f"{diretorio}/"
                f"open_meteo_{codigo}_{ano}-{mes:02d}.json"
            )

            dbutils.fs.put(
                arquivo,
                resposta.text,
                overwrite=True
            )

            total_arquivos += 1
            total_registros += total

            print(
                f"  {cidade['nome']}: "
                f"{total} registros | OK"
            )

            # Pausa para manter uma taxa moderada de chamadas
            time.sleep(0.2)

print("\n" + "=" * 50)
print("EXTRAÇÃO COMPLETA FINALIZADA")
print("Arquivos gravados:", total_arquivos)
print("Registros horários:", total_registros)
print("Erros:", total_erros)


# COMMAND ----------


# 11. Retomada da extração completa (2021-2025)

import time

total_arquivos = 0
total_registros = 0
total_pulados = 0

for ano in range(2021, 2026):
    for mes in range(1, 13):

        data_inicio = f"{ano}-{mes:02d}-01"
        ultimo_dia = calendar.monthrange(ano, mes)[1]
        data_fim = f"{ano}-{mes:02d}-{ultimo_dia}"

        total_esperado = ultimo_dia * 24

        print(f"\nProcessando {ano}-{mes:02d}")

        for codigo, cidade in CIDADES.items():

            diretorio = (
                f"{VOLUME_LANDING}/"
                f"cidade={codigo}/"
                f"ano={ano}/"
                f"mes={mes:02d}"
            )

            nome_arquivo = (
                f"open_meteo_{codigo}_{ano}-{mes:02d}.json"
            )

            arquivo = f"{diretorio}/{nome_arquivo}"

            # Verifica se o arquivo já foi gravado
            try:
                arquivos_existentes = dbutils.fs.ls(diretorio)
                nomes_existentes = {
                    item.name for item in arquivos_existentes
                }
            except Exception:
                nomes_existentes = set()

            if nome_arquivo in nomes_existentes:
                total_pulados += 1
                total_arquivos += 1
                total_registros += total_esperado
                print(f"  {cidade['nome']}: arquivo existente | PULADO")
                continue

            params = {
                "latitude": cidade["latitude"],
                "longitude": cidade["longitude"],
                "start_date": data_inicio,
                "end_date": data_fim,
                "hourly": VARIAVEIS_HORARIAS,
                "timezone": cidade["fuso"]
            }

            # Até três tentativas em caso de falha na API
            for tentativa in range(1, 4):
                try:
                    resposta = requests.get(
                        API_URL,
                        params=params,
                        timeout=(15, 180)
                    )

                    resposta.raise_for_status()
                    dados = resposta.json()

                    total = len(dados["hourly"]["time"])

                    if total != total_esperado:
                        raise ValueError(
                            f"Quantidade inesperada para "
                            f"{cidade['nome']}: {total}. "
                            f"Esperado: {total_esperado}"
                        )

                    dbutils.fs.mkdirs(diretorio)

                    dbutils.fs.put(
                        arquivo,
                        resposta.text,
                        overwrite=True
                    )

                    total_arquivos += 1
                    total_registros += total

                    print(
                        f"  {cidade['nome']}: "
                        f"{total} registros | OK"
                    )

                    break

                except requests.exceptions.RequestException as erro:
                    if tentativa == 3:
                        raise

                    espera = tentativa * 5

                    print(
                        f"  Tentativa {tentativa} falhou para "
                        f"{cidade['nome']}: {erro}"
                    )
                    print(f"  Nova tentativa em {espera} segundos.")

                    time.sleep(espera)

            time.sleep(0.2)

print("\n" + "=" * 50)
print("EXTRAÇÃO COMPLETA FINALIZADA")
print("Arquivos gravados ou já existentes:", total_arquivos)
print("Arquivos pulados:", total_pulados)
print("Registros horários:", total_registros)
print("Erros: 0")


# COMMAND ----------


# 12. Auditoria de integridade dos arquivos Landing

import json
import calendar

arquivos_validos = 0
total_registros = 0
problemas = []

for codigo, cidade in CIDADES.items():
    for ano in range(2021, 2026):
        for mes in range(1, 13):

            diretorio = (
                f"{VOLUME_LANDING}/"
                f"cidade={codigo}/"
                f"ano={ano}/"
                f"mes={mes:02d}"
            )

            nome_arquivo = (
                f"open_meteo_{codigo}_{ano}-{mes:02d}.json"
            )

            caminho = f"{diretorio}/{nome_arquivo}"

            esperado = calendar.monthrange(ano, mes)[1] * 24

            try:
                conteudo = dbutils.fs.head(caminho, 1000000)
                dados = json.loads(conteudo)

                horarios = dados["hourly"]["time"]
                temperaturas = dados["hourly"]["temperature_2m"]
                precipitacoes = dados["hourly"]["precipitation"]

                if not (
                    len(horarios) == esperado
                    and len(temperaturas) == esperado
                    and len(precipitacoes) == esperado
                ):
                    raise ValueError(
                        f"Quantidade incorreta: "
                        f"horários={len(horarios)}, "
                        f"temperaturas={len(temperaturas)}, "
                        f"precipitações={len(precipitacoes)}, "
                        f"esperado={esperado}"
                    )

                primeiro_esperado = f"{ano}-{mes:02d}-01T00:00"
                ultimo_dia = calendar.monthrange(ano, mes)[1]
                ultimo_esperado = (
                    f"{ano}-{mes:02d}-{ultimo_dia}T23:00"
                )

                if (
                    horarios[0] != primeiro_esperado
                    or horarios[-1] != ultimo_esperado
                ):
                    raise ValueError(
                        "Primeiro ou último horário inesperado"
                    )

                arquivos_validos += 1
                total_registros += len(horarios)

            except Exception as erro:
                problemas.append(
                    f"{cidade['nome']} - {ano}-{mes:02d}: {erro}"
                )

print("=" * 50)
print("AUDITORIA DO LANDING")
print("Arquivos válidos:", arquivos_validos)
print("Registros horários:", total_registros)
print("Problemas encontrados:", len(problemas))

if problemas:
    print("\nDetalhes dos problemas:")
    for problema in problemas:
        print(problema)
else:
    print("\nTodos os arquivos passaram na auditoria!")
