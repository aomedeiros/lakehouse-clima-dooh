# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver — Clima horário tipado e validado
# MAGIC
# MAGIC Lê a Bronze `clima_dooh.bronze.clima_horaria`, aplica tipagem, enriquecimento de calendário
# MAGIC e **três regras de qualidade de dados**, e grava:
# MAGIC
# MAGIC | Tabela | Conteúdo |
# MAGIC |---|---|
# MAGIC | `clima_dooh.silver.clima_horaria` | Registros aprovados nas 3 regras (1 linha por cidade × hora local) |
# MAGIC | `clima_dooh.silver.clima_horaria_rejeitados` | Registros reprovados, com o resultado de cada regra |
# MAGIC | `clima_dooh.silver.dq_resultados` | Histórico das execuções: avaliados, aprovados e reprovados por regra |
# MAGIC
# MAGIC **Regras de qualidade** (definidas em `src/clima_dooh/qualidade.py`, fonte única para notebook e testes):
# MAGIC 1. **Completude**: cidade, horário, temperatura e precipitação presentes; horário convertível.
# MAGIC 2. **Validade**: temperatura entre -20 e 50 °C; precipitação entre 0 e 200 mm/h.
# MAGIC 3. **Unicidade**: um único registro por cidade e horário local.
# MAGIC
# MAGIC **Estratégia de escrita:** recarga completa e determinística a partir da Bronze (`INSERT OVERWRITE`
# MAGIC na tabela já criada, preservando schema, comentários e histórico Delta). Reexecutar produz o mesmo resultado.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parâmetros e módulos do projeto

# COMMAND ----------

import os
import sys
import uuid

from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "clima_dooh", "Catálogo")
dbutils.widgets.text("schema_bronze", "bronze", "Schema Bronze")
dbutils.widgets.text("schema_silver", "silver", "Schema Silver")

CATALOGO = dbutils.widgets.get("catalogo").strip()
SCHEMA_BRONZE = dbutils.widgets.get("schema_bronze").strip()
SCHEMA_SILVER = dbutils.widgets.get("schema_silver").strip()

TABELA_BRONZE = f"{CATALOGO}.{SCHEMA_BRONZE}.clima_horaria"
TABELA_SILVER = f"{CATALOGO}.{SCHEMA_SILVER}.clima_horaria"
TABELA_REJEITADOS = f"{CATALOGO}.{SCHEMA_SILVER}.clima_horaria_rejeitados"
TABELA_DQ = f"{CATALOGO}.{SCHEMA_SILVER}.dq_resultados"

# O pacote src/clima_dooh fica um nível acima da pasta notebooks/ (mesma estrutura no repositório
# e no deploy do Asset Bundle). Em notebooks de workspace, o diretório atual é a pasta do notebook.
sys.path.insert(0, os.path.abspath(os.path.join(os.getcwd(), "..", "src")))
from clima_dooh.config import CIDADES, DIAS_SEMANA, FORMATO_HORARIO_ORIGEM  # noqa: E402
from clima_dooh.qualidade import CHAVE_SILVER, REGRAS  # noqa: E402

# Horários da origem são locais e sem offset: a sessão em UTC evita qualquer conversão implícita.
spark.conf.set("spark.sql.session.timeZone", "UTC")

EXECUCAO_ID = str(uuid.uuid4())
print("Bronze    :", TABELA_BRONZE)
print("Silver    :", TABELA_SILVER)
print("Regras DQ :", [r.codigo for r in REGRAS])
print("Execução  :", EXECUCAO_ID)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Contrato de entrada (Bronze)
# MAGIC Falha cedo se a Bronze não tiver as colunas das quais a Silver depende.

# COMMAND ----------

COLUNAS_BRONZE_OBRIGATORIAS = {
    "cidade", "hourly_time", "hourly_temperature_2m", "hourly_precipitation",
    "latitude", "longitude", "elevation", "timezone", "utc_offset_seconds",
    "source_file", "ingest_timestamp",
}

bronze = spark.table(TABELA_BRONZE)
faltantes = COLUNAS_BRONZE_OBRIGATORIAS - set(bronze.columns)
if faltantes:
    raise ValueError(f"Contrato da Bronze violado; colunas ausentes: {sorted(faltantes)}")
print(f"Contrato da Bronze OK ({len(COLUNAS_BRONZE_OBRIGATORIAS)} colunas obrigatórias).")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Transformação: tipagem, padronização de nomes e calendário
# MAGIC - `data_hora_local` (`TIMESTAMP_NTZ`): horário de parede da cidade, como entregue pela API.
# MAGIC   `try_to_timestamp` devolve NULL (em vez de erro) para texto inválido; a regra de completude reprova esses casos.
# MAGIC - `data_hora_utc` (`TIMESTAMP`): instante absoluto, calculado com o `utc_offset_seconds` da origem.
# MAGIC - Calendário (data, hora, dia da semana) derivado do horário **local**, que é o que importa para a operação DOOH.

# COMMAND ----------

mapa_nome = F.create_map(*[x for c, v in CIDADES.items() for x in (F.lit(c), F.lit(v["nome"]))])
mapa_uf = F.create_map(*[x for c, v in CIDADES.items() for x in (F.lit(c), F.lit(v["uf"]))])
mapa_dia = F.create_map(*[x for n, nome in DIAS_SEMANA.items() for x in (F.lit(n), F.lit(nome))])

ts_origem = F.expr(f"try_to_timestamp(hourly_time, \"{FORMATO_HORARIO_ORIGEM}\")")

silver_base = (
    bronze
    .withColumn("_ts", ts_origem)
    .select(
        F.col("cidade").alias("cidade_codigo"),
        mapa_nome[F.col("cidade")].alias("cidade_nome"),
        mapa_uf[F.col("cidade")].alias("uf"),
        F.col("_ts").cast("timestamp_ntz").alias("data_hora_local"),
        F.timestamp_seconds(F.unix_seconds("_ts") - F.col("utc_offset_seconds")).alias("data_hora_utc"),
        F.to_date("_ts").alias("data"),
        F.year("_ts").alias("ano"),
        F.month("_ts").alias("mes"),
        F.dayofmonth("_ts").alias("dia"),
        F.hour("_ts").alias("hora"),
        (F.weekday("_ts") + 1).alias("dia_semana_num"),  # ISO: 1 = segunda ... 7 = domingo
        F.col("hourly_temperature_2m").cast("double").alias("temperatura_c"),
        F.col("hourly_precipitation").cast("double").alias("precipitacao_mm"),
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        F.col("elevation").cast("double").alias("elevacao_m"),
        F.col("timezone").alias("fuso_horario"),
        F.col("utc_offset_seconds").cast("int").alias("utc_offset_segundos"),
        F.col("source_file").alias("bronze_source_file"),
        F.col("ingest_timestamp").alias("bronze_ingest_timestamp"),
    )
    .withColumn("dia_semana_nome", mapa_dia[F.col("dia_semana_num")])
    .withColumn("fim_de_semana", F.col("dia_semana_num").isin(6, 7))
    .withColumn("silver_processed_timestamp", F.current_timestamp())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Regras de qualidade
# MAGIC Cada regra vira uma coluna booleana; o registro é aprovado se as três forem verdadeiras.

# COMMAND ----------

avaliado = silver_base
for regra in REGRAS:
    avaliado = avaliado.withColumn(regra.codigo, F.coalesce(F.expr(regra.expressao_sql), F.lit(False)))

condicao_aprovado = " AND ".join(regra.codigo for regra in REGRAS)
# Sem .cache(): DataFrame.cache/persist não é suportado em compute serverless.
avaliado = avaliado.withColumn("dq_aprovado", F.expr(condicao_aprovado))

# Contagens por regra (uma única passada sobre os dados).
metricas = avaliado.agg(
    F.count("*").alias("total"),
    F.sum(F.col("dq_aprovado").cast("int")).alias("aprovados"),
    *[F.sum(F.col(r.codigo).cast("int")).alias(r.codigo) for r in REGRAS],
).first()

total = metricas["total"]
resultados_dq = [
    (r.codigo, r.dimensao, r.descricao, total, metricas[r.codigo], total - metricas[r.codigo])
    for r in REGRAS
]
resultados_dq.append(
    ("dq_geral", "Consolidado", "Registro aprovado nas três regras", total,
     metricas["aprovados"], total - metricas["aprovados"])
)

print(f"{'Regra':<22}{'Avaliados':>12}{'Aprovados':>12}{'Reprovados':>12}")
for codigo, _, _, avaliados, aprovados, reprovados in resultados_dq:
    print(f"{codigo:<22}{avaliados:>12,}{aprovados:>12,}{reprovados:>12,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Tabelas de destino (DDL documentada)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABELA_SILVER} (
    cidade_codigo               STRING        NOT NULL COMMENT 'Código da cidade (igual ao diretório cidade=<codigo> da Landing)',
    cidade_nome                 STRING        COMMENT 'Nome da cidade',
    uf                          STRING        COMMENT 'Unidade federativa',
    data_hora_local             TIMESTAMP_NTZ NOT NULL COMMENT 'Data e hora local da medição (horário de parede da cidade, sem fuso)',
    data_hora_utc               TIMESTAMP     COMMENT 'Instante da medição em UTC (data_hora_local - utc_offset_segundos)',
    data                        DATE          COMMENT 'Data local da medição',
    ano                         INT           COMMENT 'Ano da data local',
    mes                         INT           COMMENT 'Mês da data local (1-12)',
    dia                         INT           COMMENT 'Dia do mês da data local',
    hora                        INT           COMMENT 'Hora local do dia (0-23); representa a hora cheia da medição',
    dia_semana_num              INT           COMMENT 'Dia da semana ISO-8601: 1 = segunda-feira ... 7 = domingo',
    dia_semana_nome             STRING        COMMENT 'Nome do dia da semana em português',
    fim_de_semana               BOOLEAN       COMMENT 'Verdadeiro para sábado e domingo',
    temperatura_c               DOUBLE        NOT NULL COMMENT 'Temperatura do ar a 2 m de altura, em graus Celsius (Open-Meteo temperature_2m)',
    precipitacao_mm             DOUBLE        NOT NULL COMMENT 'Precipitação total da hora anterior, em milímetros (Open-Meteo precipitation)',
    latitude                    DOUBLE        COMMENT 'Latitude da célula da grade da API',
    longitude                   DOUBLE        COMMENT 'Longitude da célula da grade da API',
    elevacao_m                  DOUBLE        COMMENT 'Elevação em metros usada pela API',
    fuso_horario                STRING        COMMENT 'Fuso IANA dos horários locais',
    utc_offset_segundos         INT           COMMENT 'Deslocamento do fuso em relação ao UTC, em segundos',
    bronze_source_file          STRING        COMMENT 'Rastreabilidade: arquivo JSON de origem na Landing (source_file da Bronze)',
    bronze_ingest_timestamp     TIMESTAMP     COMMENT 'Rastreabilidade: momento da ingestão na Bronze',
    silver_processed_timestamp  TIMESTAMP     COMMENT 'Momento do processamento na Silver'
)
USING DELTA
COMMENT 'Silver: clima horário tipado, enriquecido com calendário local e aprovado nas 3 regras de qualidade (completude, validade, unicidade). 1 linha por cidade x hora local.'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABELA_DQ} (
    execucao_id     STRING    COMMENT 'Identificador da execução do notebook Silver',
    executado_em    TIMESTAMP COMMENT 'Momento da execução',
    regra           STRING    COMMENT 'Código da regra (dq_geral = consolidado das três)',
    dimensao        STRING    COMMENT 'Dimensão de qualidade avaliada',
    descricao       STRING    COMMENT 'Descrição da regra',
    avaliados       BIGINT    COMMENT 'Registros avaliados',
    aprovados       BIGINT    COMMENT 'Registros aprovados na regra',
    reprovados      BIGINT    COMMENT 'Registros reprovados na regra',
    pct_aprovados   DOUBLE    COMMENT 'Percentual de aprovados (0-100)'
)
USING DELTA
COMMENT 'Silver: histórico de resultados das regras de qualidade de dados, uma linha por regra por execução.'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Gravação
# MAGIC - Silver: aprovados, `INSERT OVERWRITE` (recarga determinística a partir da Bronze).
# MAGIC - Rejeitados: reprovados com as flags de cada regra (substituída a cada execução).
# MAGIC - Resultados DQ: anexados (histórico).

# COMMAND ----------

colunas_silver = spark.table(TABELA_SILVER).columns
aprovados_df = avaliado.filter("dq_aprovado").select(*colunas_silver)
aprovados_df.write.insertInto(TABELA_SILVER, overwrite=True)

colunas_dq = [r.codigo for r in REGRAS]
(
    avaliado.filter("NOT dq_aprovado")
    .select(*colunas_silver, *colunas_dq)
    .write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable(TABELA_REJEITADOS)
)
spark.sql(
    f"COMMENT ON TABLE {TABELA_REJEITADOS} IS "
    "'Silver: registros reprovados em ao menos uma regra de qualidade; colunas dq0* indicam o resultado de cada regra.'"
)

df_dq = spark.createDataFrame(
    [(EXECUCAO_ID, cod, dim, desc, int(av), int(ap), int(rp), round(100.0 * ap / av, 4) if av else None)
     for cod, dim, desc, av, ap, rp in resultados_dq],
    "execucao_id string, regra string, dimensao string, descricao string, "
    "avaliados bigint, aprovados bigint, reprovados bigint, pct_aprovados double",
).withColumn("executado_em", F.current_timestamp())
df_dq.select(*spark.table(TABELA_DQ).columns).write.insertInto(TABELA_DQ)

print("Gravação concluída.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Conferência da Silver
# MAGIC - Silver + rejeitados = Bronze (nenhum registro perdido).
# MAGIC - Chave `(cidade_codigo, data_hora_local)` única na Silver.
# MAGIC - Todos os códigos de cidade mapeados para nome e UF.

# COMMAND ----------

silver = spark.table(TABELA_SILVER)
n_bronze = bronze.count()
n_silver = silver.count()
n_rejeitados = spark.table(TABELA_REJEITADOS).count()
n_chaves = silver.select(*CHAVE_SILVER).distinct().count()
n_sem_nome = silver.filter("cidade_nome IS NULL OR uf IS NULL").count()

print(f"Bronze     : {n_bronze:,}")
print(f"Silver     : {n_silver:,}")
print(f"Rejeitados : {n_rejeitados:,}")
print(f"Chaves     : {n_chaves:,}")
print(f"Sem nome/UF: {n_sem_nome:,}")

display(
    silver.groupBy("cidade_codigo", "cidade_nome", "uf")
    .agg(F.count("*").alias("registros"), F.min("data_hora_local").alias("inicio"),
         F.max("data_hora_local").alias("fim"))
    .orderBy("cidade_codigo")
)

assert n_silver + n_rejeitados == n_bronze, "Silver + rejeitados diferente da Bronze"
assert n_chaves == n_silver, "Chave duplicada na Silver"
assert n_sem_nome == 0, "Código de cidade sem mapeamento de nome/UF"
print("Silver conferida com sucesso.")
