# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Validação — Testes de integridade das tabelas
# MAGIC
# MAGIC Bateria de testes executada como **última tarefa do Job**, depois da Gold. Verifica, sobre os dados reais:
# MAGIC Bronze (completude da ingestão), Silver (tipagem, calendário, regras de qualidade, rastreabilidade)
# MAGIC e Gold (granularidade e reconciliação com a Silver). Qualquer falha interrompe o Job.
# MAGIC
# MAGIC Somente leitura: este notebook não grava nada.

# COMMAND ----------

from decimal import Decimal

from pyspark.sql import functions as F

dbutils.widgets.text("catalogo", "clima_dooh", "Catálogo")
CATALOGO = dbutils.widgets.get("catalogo").strip()

# Mesma convenção da Silver: sessão em UTC para comparar horário local (NTZ) e UTC sem conversões implícitas.
spark.conf.set("spark.sql.session.timeZone", "UTC")

BRONZE = spark.table(f"{CATALOGO}.bronze.clima_horaria")
SILVER = spark.table(f"{CATALOGO}.silver.clima_horaria")
REJEITADOS = spark.table(f"{CATALOGO}.silver.clima_horaria_rejeitados")
DQ = spark.table(f"{CATALOGO}.silver.dq_resultados")
GOLD = spark.table(f"{CATALOGO}.gold.clima_indicadores")

resultados = []


def verificar(camada, teste, obtido, esperado):
    """Registra um teste comparando valor obtido e esperado.

    Números são comparados como float com tolerância, para que DECIMAL x DOUBLE com o mesmo valor
    não gere falso negativo. Demais tipos são comparados por igualdade.
    """
    numericos = (int, float, Decimal)
    if (isinstance(obtido, numericos) and isinstance(esperado, numericos)
            and not isinstance(obtido, bool) and not isinstance(esperado, bool)):
        aprovado = abs(float(obtido) - float(esperado)) <= 1e-9
    else:
        aprovado = obtido == esperado
    resultados.append((camada, teste, str(obtido), str(esperado), aprovado))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze

# COMMAND ----------

b = BRONZE.agg(
    F.count("*").alias("n"),
    F.countDistinct("cidade", "hourly_time").alias("chaves"),
    F.countDistinct("source_file").alias("arquivos"),
    F.countDistinct("cidade").alias("cidades"),
    F.count_if(F.col("_rescued_data").isNotNull()).alias("rescued"),
    F.count_if(F.col("source_file").isNull() | F.col("ingest_timestamp").isNull()).alias("sem_controle"),
).first()

verificar("Bronze", "Registros = chaves distintas (sem duplicidade)", b["n"], b["chaves"])
verificar("Bronze", "Arquivos de origem ingeridos", b["arquivos"], 720)
verificar("Bronze", "Cidades", b["cidades"], 12)
verificar("Bronze", "Registros fora do schema (_rescued_data)", b["rescued"], 0)
verificar("Bronze", "Registros sem colunas de controle", b["sem_controle"], 0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver

# COMMAND ----------

s = SILVER.agg(
    F.count("*").alias("n"),
    F.countDistinct("cidade_codigo", "data_hora_local").alias("chaves"),
    F.countDistinct("cidade_codigo").alias("cidades"),
    F.min("data").cast("string").alias("inicio"),
    F.max("data").cast("string").alias("fim"),
    F.count_if(F.col("cidade_nome").isNull() | F.col("uf").isNull()).alias("sem_nome"),
    # Dia da semana ISO recalculado de forma independente (dayofweek: 1 = domingo).
    F.count_if(((F.dayofweek("data") + 5) % 7 + 1) != F.col("dia_semana_num")).alias("dia_semana_errado"),
    F.count_if(F.hour("data_hora_local") != F.col("hora")).alias("hora_errada"),
    F.count_if(F.to_date("data_hora_local") != F.col("data")).alias("data_errada"),
    F.count_if(
        F.unix_timestamp(F.col("data_hora_local").cast("timestamp")) - F.col("utc_offset_segundos")
        != F.unix_timestamp("data_hora_utc")
    ).alias("utc_errado"),
    F.count_if(F.col("bronze_source_file").isNull()).alias("sem_rastreio"),
    F.count_if((F.col("temperatura_c") < -20) | (F.col("temperatura_c") > 50)).alias("temp_fora"),
    F.count_if((F.col("precipitacao_mm") < 0) | (F.col("precipitacao_mm") > 200)).alias("precip_fora"),
).first()
n_rejeitados = REJEITADOS.count()

verificar("Silver", "Silver + rejeitados = Bronze", s["n"] + n_rejeitados, b["n"])
verificar("Silver", "Chave (cidade, data_hora_local) única", s["n"], s["chaves"])
verificar("Silver", "Cidades", s["cidades"], 12)
verificar("Silver", "Data inicial", s["inicio"], "2021-01-01")
verificar("Silver", "Data final", s["fim"], "2025-12-31")
verificar("Silver", "Cidades sem nome/UF", s["sem_nome"], 0)
verificar("Silver", "Dia da semana inconsistente", s["dia_semana_errado"], 0)
verificar("Silver", "Hora inconsistente", s["hora_errada"], 0)
verificar("Silver", "Data inconsistente", s["data_errada"], 0)
verificar("Silver", "UTC inconsistente com offset", s["utc_errado"], 0)
verificar("Silver", "Registros sem rastreabilidade com a Bronze", s["sem_rastreio"], 0)
verificar("Silver", "Temperaturas fora da faixa da regra DQ02", s["temp_fora"], 0)
verificar("Silver", "Precipitações fora da faixa da regra DQ02", s["precip_fora"], 0)

# Última execução das regras de qualidade.
ultima = DQ.orderBy(F.col("executado_em").desc()).first()["execucao_id"]
dq = {r["regra"]: r for r in DQ.filter(F.col("execucao_id") == ultima).collect()}
verificar("DQ", "Regras registradas na última execução (3 + consolidado)", len(dq), 4)
verificar("DQ", "Exatamente três regras", len([k for k in dq if k != "dq_geral"]), 3)
verificar("DQ", "Aprovados + reprovados = avaliados (todas as regras)",
          all(r["aprovados"] + r["reprovados"] == r["avaliados"] for r in dq.values()), True)
verificar("DQ", "Consolidado: aprovados = linhas da Silver", dq["dq_geral"]["aprovados"], s["n"])
verificar("DQ", "Consolidado: reprovados = linhas de rejeitados", dq["dq_geral"]["reprovados"], n_rejeitados)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold

# COMMAND ----------

g = GOLD.agg(
    F.count("*").alias("n"),
    F.countDistinct("cidade_codigo", "dia_semana_num", "hora").alias("chaves"),
    F.sum("qtd_observacoes").alias("obs"),
    F.count_if((F.col("frequencia_chuva_pct") < 0) | (F.col("frequencia_chuva_pct") > 100)).alias("freq_fora"),
    F.count_if(~((F.col("temperatura_min_c") <= F.col("temperatura_media_c"))
                 & (F.col("temperatura_media_c") <= F.col("temperatura_max_c")))).alias("ordem_temp"),
    F.count_if(F.col("qtd_horas_com_chuva") > F.col("qtd_observacoes")).alias("chuva_maior_obs"),
    F.count_if(F.col("qtd_horas_chuva_relevante") > F.col("qtd_horas_com_chuva")).alias("relevante_maior"),
    F.count_if(F.col("contexto_dooh_sugerido").isNull() | F.col("nivel_chuva").isNull()
               | F.col("faixa_temperatura").isNull()).alias("sem_classe"),
).first()

verificar("Gold", "Linhas = 12 cidades x 7 dias x 24 horas", g["n"], 2016)
verificar("Gold", "Granularidade única (cidade, dia, hora)", g["chaves"], g["n"])
verificar("Gold", "Soma de observações = linhas da Silver", g["obs"], s["n"])
verificar("Gold", "Frequência de chuva fora de 0-100%", g["freq_fora"], 0)
verificar("Gold", "Mínima <= média <= máxima", g["ordem_temp"], 0)
verificar("Gold", "Horas com chuva <= observações", g["chuva_maior_obs"], 0)
verificar("Gold", "Horas de chuva relevante <= horas com chuva", g["relevante_maior"], 0)
verificar("Gold", "Linhas sem classificação comercial", g["sem_classe"], 0)

# Recalcula uma célula da Gold diretamente da Silver (São Paulo, segunda-feira, 18h).
ref = (
    SILVER.filter("cidade_codigo = 'sao_paulo' AND dia_semana_num = 1 AND hora = 18")
    .agg(F.count("*").alias("obs"),
         F.round(F.avg("temperatura_c"), 2).alias("temp"),
         F.round(F.sum("precipitacao_mm"), 1).alias("prec"),
         F.round(100.0 * F.count_if(F.col("precipitacao_mm") > 0) / F.count("*"), 2).alias("freq"),
         F.round(100.0 * F.count_if(F.col("precipitacao_mm") >= 1.0) / F.count("*"), 2).alias("freq_rel"))
    .first()
)
cel = GOLD.filter("cidade_codigo = 'sao_paulo' AND dia_semana_num = 1 AND hora = 18").first()
verificar("Gold", "SP/seg/18h: observações", cel["qtd_observacoes"], ref["obs"])
verificar("Gold", "SP/seg/18h: temperatura média", cel["temperatura_media_c"], ref["temp"])
verificar("Gold", "SP/seg/18h: precipitação acumulada", cel["precipitacao_acumulada_mm"], ref["prec"])
verificar("Gold", "SP/seg/18h: frequência de chuva", cel["frequencia_chuva_pct"], ref["freq"])
verificar("Gold", "SP/seg/18h: frequência de chuva relevante", cel["frequencia_chuva_relevante_pct"], ref["freq_rel"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resultado

# COMMAND ----------

df_resultados = spark.createDataFrame(
    resultados, "camada string, teste string, obtido string, esperado string, aprovado boolean"
)
display(df_resultados)

falhas = [r for r in resultados if not r[4]]
print(f"{len(resultados) - len(falhas)}/{len(resultados)} testes aprovados")
for camada, teste, obtido, esperado, _ in falhas:
    print(f"FALHOU [{camada}] {teste}: obtido={obtido} esperado={esperado}")

if falhas:
    raise AssertionError(f"{len(falhas)} teste(s) de validação falharam")

dbutils.notebook.exit(f"{len(resultados)}/{len(resultados)} testes aprovados")
