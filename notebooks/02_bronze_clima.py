# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze — Clima horário (Open-Meteo)
# MAGIC
# MAGIC Ingestão dos JSON originais da Landing para a tabela Delta **`clima_dooh.bronze.clima_horaria`**.
# MAGIC
# MAGIC | Item | Valor |
# MAGIC |---|---|
# MAGIC | Origem | `/Volumes/clima_dooh/bronze/landing/cidade=<codigo>/ano=<AAAA>/mes=<MM>/open_meteo_<codigo>_<AAAA>-<MM>.json` |
# MAGIC | Formato | 1 objeto JSON por arquivo (multiLine), arrays paralelos em `hourly` |
# MAGIC | Destino | Delta `clima_dooh.bronze.clima_horaria` (1 linha por cidade × hora) |
# MAGIC | Chave natural | `cidade` + `hourly_time` |
# MAGIC | Modo padrão | Auto Loader (`cloudFiles`) com `trigger(availableNow=True)` |
# MAGIC | Alternativa | Leitura batch (`spark.read`), sem checkpoint |
# MAGIC | Idempotência | Checkpoint do Auto Loader **+** `MERGE` insert-only pela chave natural |
# MAGIC
# MAGIC **Princípios da camada Bronze**
# MAGIC - Valores preservados como vieram da API (nomes de origem, horário local em texto ISO-8601).
# MAGIC   Renomeação, tipagem de datas e regras de qualidade ficam na Silver.
# MAGIC - A única transformação estrutural é o `explode` dos arrays paralelos de `hourly`,
# MAGIC   feito com `arrays_zip` para manter a correspondência posicional horário ↔ temperatura ↔ precipitação.
# MAGIC - A cidade não existe no JSON (só latitude/longitude); ela é extraída do caminho do arquivo.
# MAGIC - Colunas de controle: `source_file`, `source_file_modification_time`, `ingest_timestamp`.
# MAGIC - `_rescued_data` guarda qualquer campo fora do schema esperado (nada é descartado silenciosamente).

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parâmetros
# MAGIC Widgets permitem que o Job (YAML / Asset Bundle) passe os valores via `base_parameters`.

# COMMAND ----------

dbutils.widgets.text("catalogo", "clima_dooh", "Catálogo")
dbutils.widgets.text("schema_bronze", "bronze", "Schema Bronze")
dbutils.widgets.text("tabela_bronze", "clima_horaria", "Tabela Bronze")
dbutils.widgets.text("landing_path", "/Volumes/clima_dooh/bronze/landing", "Caminho da Landing")
dbutils.widgets.text(
    "checkpoint_path",
    "/Volumes/clima_dooh/bronze/checkpoints/clima_horaria",
    "Checkpoint do Auto Loader",
)
dbutils.widgets.dropdown("modo_ingestao", "autoloader", ["autoloader", "batch"], "Modo de ingestão")

CATALOGO = dbutils.widgets.get("catalogo").strip()
SCHEMA_BRONZE = dbutils.widgets.get("schema_bronze").strip()
TABELA = dbutils.widgets.get("tabela_bronze").strip()
LANDING_PATH = dbutils.widgets.get("landing_path").strip().rstrip("/")
CHECKPOINT_PATH = dbutils.widgets.get("checkpoint_path").strip().rstrip("/")
MODO_INGESTAO = dbutils.widgets.get("modo_ingestao").strip().lower()

TABELA_BRONZE = f"{CATALOGO}.{SCHEMA_BRONZE}.{TABELA}"

# Glob restrito ao layout gerado pelo notebook 01: evita ler qualquer outro arquivo
# que venha a existir no volume.
LANDING_GLOB = f"{LANDING_PATH}/cidade=*/ano=*/mes=*/open_meteo_*.json"

if MODO_INGESTAO not in ("autoloader", "batch"):
    raise ValueError(f"modo_ingestao inválido: {MODO_INGESTAO!r} (use 'autoloader' ou 'batch')")

print("Tabela Bronze :", TABELA_BRONZE)
print("Landing (glob):", LANDING_GLOB)
print("Modo          :", MODO_INGESTAO)
if MODO_INGESTAO == "autoloader":
    print("Checkpoint    :", CHECKPOINT_PATH)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Schema explícito da origem
# MAGIC Definido a partir da auditoria dos 720 arquivos (todas as chaves e tipos são idênticos em todos eles).
# MAGIC Um schema explícito:
# MAGIC - dispensa a inferência (e o `cloudFiles.schemaLocation`) no Auto Loader;
# MAGIC - garante tipos estáveis entre execuções;
# MAGIC - envia para `_rescued_data` qualquer campo novo ou com tipo divergente.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

SCHEMA_ORIGEM = StructType([
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("generationtime_ms", DoubleType()),
    StructField("utc_offset_seconds", LongType()),
    StructField("timezone", StringType()),
    StructField("timezone_abbreviation", StringType()),
    StructField("elevation", DoubleType()),
    StructField("hourly_units", StructType([
        StructField("time", StringType()),
        StructField("temperature_2m", StringType()),
        StructField("precipitation", StringType()),
    ])),
    StructField("hourly", StructType([
        StructField("time", ArrayType(StringType())),
        StructField("temperature_2m", ArrayType(DoubleType())),
        StructField("precipitation", ArrayType(DoubleType())),
    ])),
])

# Opções de leitura comuns aos dois modos.
OPCOES_JSON = {
    "multiLine": "true",               # cada arquivo é um único objeto JSON
    "rescuedDataColumn": "_rescued_data",
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Tabela de destino (DDL documentada)
# MAGIC Criada apenas se não existir. Os comentários ficam registrados no Unity Catalog.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {TABELA_BRONZE} (
    cidade                         STRING    COMMENT 'Código da cidade, extraído do caminho cidade=<codigo> na Landing (o JSON não traz a cidade)',
    hourly_time                    STRING    COMMENT 'Horário local da medição, ISO-8601 sem offset (yyyy-MM-ddTHH:mm), conforme o fuso em timezone',
    hourly_temperature_2m          DOUBLE    COMMENT 'Temperatura do ar a 2 m (unidade em unit_temperature_2m, °C)',
    hourly_precipitation           DOUBLE    COMMENT 'Precipitação acumulada na hora (unidade em unit_precipitation, mm)',
    latitude                       DOUBLE    COMMENT 'Latitude da célula da grade retornada pela API',
    longitude                      DOUBLE    COMMENT 'Longitude da célula da grade retornada pela API',
    elevation                      DOUBLE    COMMENT 'Elevação (m) usada pela API',
    timezone                       STRING    COMMENT 'Fuso IANA dos horários (ex.: America/Sao_Paulo)',
    timezone_abbreviation          STRING    COMMENT 'Abreviação do fuso retornada pela API (ex.: GMT-3)',
    utc_offset_seconds             BIGINT    COMMENT 'Deslocamento do fuso em relação ao UTC, em segundos',
    generationtime_ms              DOUBLE    COMMENT 'Tempo de geração da resposta na API (ms)',
    unit_time                      STRING    COMMENT 'Unidade de hourly.time informada pela API',
    unit_temperature_2m            STRING    COMMENT 'Unidade de hourly.temperature_2m informada pela API',
    unit_precipitation             STRING    COMMENT 'Unidade de hourly.precipitation informada pela API',
    _rescued_data                  STRING    COMMENT 'Campos fora do schema esperado (NULL quando o arquivo segue o contrato)',
    source_file                    STRING    COMMENT 'Controle: caminho completo do arquivo JSON de origem na Landing',
    source_file_modification_time  TIMESTAMP COMMENT 'Controle: data de modificação do arquivo de origem',
    ingest_timestamp               TIMESTAMP COMMENT 'Controle: momento da ingestão na Bronze'
)
USING DELTA
COMMENT 'Bronze: registros horários de temperatura e precipitação (Open-Meteo Historical API), 1 linha por cidade x hora, valores como recebidos da origem.'
""")

print(f"Tabela {TABELA_BRONZE} disponível.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Transformação: arquivo JSON → registros horários
# MAGIC `arrays_zip` combina os três arrays pela posição e `explode` gera uma linha por hora,
# MAGIC preservando a correspondência horário ↔ temperatura ↔ precipitação.
# MAGIC Os metadados do arquivo vêm da coluna oculta `_metadata`, compatível com Unity Catalog
# MAGIC e serverless (`input_file_name()` não é suportado nesses ambientes).

# COMMAND ----------

def transformar_bronze(df_origem):
    """Converte o DataFrame bruto (1 linha por arquivo) em 1 linha por cidade x hora."""
    return (
        df_origem
        .select(
            "*",
            F.col("_metadata.file_path").alias("source_file"),
            F.col("_metadata.file_modification_time").alias("source_file_modification_time"),
            F.explode(
                F.arrays_zip(
                    F.col("hourly.time"),
                    F.col("hourly.temperature_2m"),
                    F.col("hourly.precipitation"),
                )
            ).alias("registro"),
        )
        .select(
            F.regexp_extract("source_file", r"cidade=([^/]+)/", 1).alias("cidade"),
            F.col("registro.time").alias("hourly_time"),
            F.col("registro.temperature_2m").alias("hourly_temperature_2m"),
            F.col("registro.precipitation").alias("hourly_precipitation"),
            "latitude",
            "longitude",
            "elevation",
            "timezone",
            "timezone_abbreviation",
            "utc_offset_seconds",
            "generationtime_ms",
            F.col("hourly_units.time").alias("unit_time"),
            F.col("hourly_units.temperature_2m").alias("unit_temperature_2m"),
            F.col("hourly_units.precipitation").alias("unit_precipitation"),
            "_rescued_data",
            "source_file",
            "source_file_modification_time",
            F.current_timestamp().alias("ingest_timestamp"),
        )
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Escrita idempotente (MERGE insert-only)
# MAGIC - Insere apenas chaves `(cidade, hourly_time)` ainda inexistentes na tabela.
# MAGIC - Reexecutar o notebook, reprocessar um arquivo ou recriar o checkpoint **não duplica** registros.
# MAGIC - Registros já gravados não são sobrescritos (Bronze é histórico de ingestão).
# MAGIC - A mesma função é usada no `foreachBatch` do Auto Loader e no modo batch.

# COMMAND ----------

CHAVE_NATURAL = ["cidade", "hourly_time"]


def gravar_lote(df_lote, batch_id=None):
    """Grava um lote na Bronze via MERGE insert-only pela chave natural."""
    from delta.tables import DeltaTable

    sessao = df_lote.sparkSession  # sessão do próprio lote (exigência do foreachBatch em serverless)
    df_lote = df_lote.dropDuplicates(CHAVE_NATURAL)  # proteção contra repetição dentro do lote

    (
        DeltaTable.forName(sessao, TABELA_BRONZE).alias("t")
        .merge(
            df_lote.alias("s"),
            " AND ".join(f"t.{c} = s.{c}" for c in CHAVE_NATURAL),
        )
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"Lote {batch_id}: MERGE concluído.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Execução
# MAGIC **Auto Loader** (padrão): `trigger(availableNow=True)` processa todos os arquivos novos e encerra,
# MAGIC o único trigger de streaming suportado em compute serverless (Free Edition). O checkpoint registra
# MAGIC os arquivos já ingeridos; por isso o volume do checkpoint precisa existir. O notebook **não** cria o volume.
# MAGIC
# MAGIC **Batch** (alternativa): lê todos os arquivos a cada execução e depende só do MERGE para não duplicar.

# COMMAND ----------

def volume_existe(caminho):
    """Verifica se o volume (/Volumes/<cat>/<schema>/<volume>) do caminho informado existe."""
    raiz_volume = "/".join(caminho.split("/")[:5])
    try:
        dbutils.fs.ls(raiz_volume)
        return True
    except Exception:
        return False


linhas_antes = spark.table(TABELA_BRONZE).count()

if MODO_INGESTAO == "autoloader":
    if not volume_existe(CHECKPOINT_PATH):
        raise RuntimeError(
            f"Volume do checkpoint inexistente para '{CHECKPOINT_PATH}'. "
            "Crie o volume (ex.: CREATE VOLUME clima_dooh.bronze.checkpoints) "
            "ou execute com modo_ingestao=batch."
        )

    df_stream = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.includeExistingFiles", "true")  # inclui os 720 arquivos já existentes
        .options(**OPCOES_JSON)
        .schema(SCHEMA_ORIGEM)
        .load(LANDING_GLOB)
    )

    consulta = (
        transformar_bronze(df_stream)
        .writeStream
        .foreachBatch(gravar_lote)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .queryName("bronze_clima_horaria")
        .start()
    )
    consulta.awaitTermination()

else:
    df_batch = (
        spark.read
        .options(**OPCOES_JSON)
        .schema(SCHEMA_ORIGEM)
        .json(LANDING_GLOB)
    )
    gravar_lote(transformar_bronze(df_batch), batch_id="batch")

linhas_depois = spark.table(TABELA_BRONZE).count()
print(f"Linhas antes: {linhas_antes:,} | depois: {linhas_depois:,} | inseridas: {linhas_depois - linhas_antes:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Conferência da Bronze
# MAGIC Verificações de integridade da ingestão (não são as regras de qualidade da Silver):
# MAGIC 1. Nenhuma chave `(cidade, hourly_time)` duplicada.
# MAGIC 2. Cada arquivo gerou exatamente `dias_do_mês × 24` linhas (prova que o explode não perdeu nem criou linhas).
# MAGIC 3. Nenhum registro com `_rescued_data` (todos os arquivos seguem o schema).
# MAGIC 4. Nenhuma `cidade` vazia (extração do caminho funcionou).

# COMMAND ----------

bronze = spark.table(TABELA_BRONZE)

resumo = bronze.agg(
    F.count("*").alias("registros"),
    F.countDistinct("cidade", "hourly_time").alias("chaves_distintas"),
    F.countDistinct("cidade").alias("cidades"),
    F.countDistinct("source_file").alias("arquivos"),
    F.sum(F.when(F.col("_rescued_data").isNotNull(), 1).otherwise(0)).alias("com_rescued_data"),
    F.sum(F.when(F.col("cidade") == "", 1).otherwise(0)).alias("sem_cidade"),
    F.min("hourly_time").alias("primeiro_horario"),
    F.max("hourly_time").alias("ultimo_horario"),
).first()

# Linhas por arquivo x linhas esperadas pelo calendário (ano/mês do caminho).
por_arquivo = (
    bronze.groupBy("source_file")
    .agg(F.count("*").alias("linhas"))
    .withColumn("ano", F.regexp_extract("source_file", r"ano=(\d{4})", 1).cast("int"))
    .withColumn("mes", F.regexp_extract("source_file", r"mes=(\d{2})", 1).cast("int"))
    .withColumn("esperado", F.dayofmonth(F.last_day(F.make_date("ano", "mes", F.lit(1)))) * 24)
)
arquivos_divergentes = por_arquivo.filter(F.col("linhas") != F.col("esperado")).count()

print("=" * 50)
print("CONFERÊNCIA DA BRONZE")
print(f"Registros            : {resumo['registros']:,}")
print(f"Chaves distintas     : {resumo['chaves_distintas']:,}")
print(f"Cidades              : {resumo['cidades']}")
print(f"Arquivos de origem   : {resumo['arquivos']}")
print(f"Período              : {resumo['primeiro_horario']} → {resumo['ultimo_horario']}")
print(f"Com _rescued_data    : {resumo['com_rescued_data']}")
print(f"Sem cidade           : {resumo['sem_cidade']}")
print(f"Arquivos divergentes : {arquivos_divergentes}")

falhas = []
if resumo["registros"] != resumo["chaves_distintas"]:
    falhas.append("chaves duplicadas")
if arquivos_divergentes:
    falhas.append(f"{arquivos_divergentes} arquivo(s) com quantidade de linhas inesperada")
if resumo["com_rescued_data"]:
    falhas.append("registros com _rescued_data")
if resumo["sem_cidade"]:
    falhas.append("registros sem cidade")

if falhas:
    display(por_arquivo.filter(F.col("linhas") != F.col("esperado")))
    raise AssertionError("Conferência da Bronze falhou: " + "; ".join(falhas))

print("\nBronze conferida com sucesso.")
