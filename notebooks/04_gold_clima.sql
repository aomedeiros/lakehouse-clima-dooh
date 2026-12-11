-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 · Gold — Indicadores climáticos para DOOH
-- MAGIC
-- MAGIC **Pergunta de negócio:** quais são os padrões históricos de precipitação e temperatura, por cidade,
-- MAGIC dia da semana e horário, nas 12 cidades selecionadas, e como esses padrões podem apoiar o
-- MAGIC planejamento comercial e a ativação de campanhas DOOH contextualizadas pelas condições climáticas?
-- MAGIC
-- MAGIC **Tabela:** `clima_dooh.gold.clima_indicadores` — 1 linha por **cidade × dia da semana × hora local**
-- MAGIC (12 × 7 × 24 = 2.016 linhas), agregando 2021-01-01 a 2025-12-31 a partir da Silver.
-- MAGIC
-- MAGIC > **Importante:** os indicadores descrevem o **clima histórico**. Eles apontam janelas em que uma
-- MAGIC > mensagem contextualizada (ex.: chuva, calor) tende a fazer sentido, mas **não medem nem comprovam
-- MAGIC > audiência, impacto ou receita** de campanhas. Para isso seriam necessários dados de audiência e de
-- MAGIC > resultado, que não fazem parte deste projeto.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Parâmetro
-- MAGIC `catalogo` é preenchido pelo Job (parâmetro de job) ou pelo widget, na execução interativa.

-- COMMAND ----------

CREATE WIDGET TEXT catalogo DEFAULT "clima_dooh";

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalogo);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Criação da tabela Gold
-- MAGIC
-- MAGIC | Métrica | Definição |
-- MAGIC |---|---|
-- MAGIC | `qtd_observacoes` | Horas observadas na combinação (≈ 52 semanas × 5 anos ≈ 261) |
-- MAGIC | `temperatura_media_c` / `_min_c` / `_max_c` | Média, mínima e máxima da temperatura horária (°C) |
-- MAGIC | `precipitacao_media_mm` | Média da precipitação horária, incluindo horas sem chuva (mm/h) |
-- MAGIC | `precipitacao_acumulada_mm` | Soma da precipitação no período inteiro para a combinação (mm) |
-- MAGIC | `qtd_horas_com_chuva` | Horas com precipitação > 0 mm (resolução da API: 0,1 mm) |
-- MAGIC | `frequencia_chuva_pct` | `qtd_horas_com_chuva / qtd_observacoes × 100`: frequência histórica observada de chuva naquela hora em 2021–2025 (não é previsão nem probabilidade futura) |
-- MAGIC | `intensidade_media_chuva_mm` | Precipitação média **apenas nas horas com chuva** (mm/h) |
-- MAGIC | `qtd_horas_chuva_relevante` | Horas com precipitação ≥ 1,0 mm (chuva perceptível na rua) |
-- MAGIC | `frequencia_chuva_relevante_pct` | `qtd_horas_chuva_relevante / qtd_observacoes × 100` |
-- MAGIC | `faixa_temperatura` | Frio (< 18 °C), Ameno (18–24), Quente (24–28), Muito quente (≥ 28), pela temperatura média |
-- MAGIC | `nivel_chuva` | Baixo (< 3%), Moderado (3–6%), Alto (≥ 6%), pela frequência de chuva **relevante** |
-- MAGIC | `contexto_dooh_sugerido` | Chuva (nível Alto) › Calor (Quente/Muito quente) › Frio › Neutro |
-- MAGIC
-- MAGIC As faixas são **critérios do projeto**, para leitura comercial; podem ser ajustadas sem alterar as métricas base.
-- MAGIC
-- MAGIC **Por que duas frequências de chuva?** A Open-Meteo Historical usa reanálise (modelo), que registra muitas horas
-- MAGIC com garoa de 0,1–0,4 mm. Com o critério "> 0 mm", Recife aparece com chuva em ~48% das horas. A frequência
-- MAGIC "> 0" é mantida como indicador bruto; a classificação comercial usa a chuva **relevante** (≥ 1 mm/h).

-- COMMAND ----------

CREATE OR REPLACE TABLE gold.clima_indicadores
COMMENT 'Gold: indicadores históricos (2021-2025) de temperatura e precipitação por cidade, dia da semana e hora local, para planejamento de campanhas DOOH contextualizadas por clima. Não mede audiência nem resultado de campanhas.'
AS
WITH agregado AS (
  SELECT
    cidade_codigo,
    cidade_nome,
    uf,
    dia_semana_num,
    dia_semana_nome,
    hora,
    dia_semana_num IN (6, 7)                                        AS fim_de_semana,
    COUNT(*)                                                        AS qtd_observacoes,
    ROUND(AVG(temperatura_c), 2)                                    AS temperatura_media_c,
    MIN(temperatura_c)                                              AS temperatura_min_c,
    MAX(temperatura_c)                                              AS temperatura_max_c,
    ROUND(AVG(precipitacao_mm), 3)                                  AS precipitacao_media_mm,
    ROUND(SUM(precipitacao_mm), 1)                                  AS precipitacao_acumulada_mm,
    COUNT_IF(precipitacao_mm > 0)                                   AS qtd_horas_com_chuva,
    -- CAST para DOUBLE: o literal 100.0 seria DECIMAL em Spark SQL, e as métricas da Gold são todas DOUBLE.
    ROUND(CAST(100 * COUNT_IF(precipitacao_mm > 0) AS DOUBLE) / COUNT(*), 2) AS frequencia_chuva_pct,
    ROUND(AVG(CASE WHEN precipitacao_mm > 0 THEN precipitacao_mm END), 3) AS intensidade_media_chuva_mm,
    COUNT_IF(precipitacao_mm >= 1.0)                                AS qtd_horas_chuva_relevante,
    ROUND(CAST(100 * COUNT_IF(precipitacao_mm >= 1.0) AS DOUBLE) / COUNT(*), 2) AS frequencia_chuva_relevante_pct,
    MIN(data)                                                       AS periodo_inicio,
    MAX(data)                                                       AS periodo_fim
  FROM silver.clima_horaria
  GROUP BY cidade_codigo, cidade_nome, uf, dia_semana_num, dia_semana_nome, hora
),
classificado AS (
  SELECT
    *,
    CASE
      WHEN temperatura_media_c < 18 THEN 'Frio'
      WHEN temperatura_media_c < 24 THEN 'Ameno'
      WHEN temperatura_media_c < 28 THEN 'Quente'
      ELSE 'Muito quente'
    END AS faixa_temperatura,
    CASE
      WHEN frequencia_chuva_relevante_pct < 3 THEN 'Baixo'
      WHEN frequencia_chuva_relevante_pct < 6 THEN 'Moderado'
      ELSE 'Alto'
    END AS nivel_chuva
  FROM agregado
)
SELECT
  cidade_codigo,
  cidade_nome,
  uf,
  dia_semana_num,
  dia_semana_nome,
  hora,
  fim_de_semana,
  qtd_observacoes,
  temperatura_media_c,
  temperatura_min_c,
  temperatura_max_c,
  precipitacao_media_mm,
  precipitacao_acumulada_mm,
  qtd_horas_com_chuva,
  frequencia_chuva_pct,
  intensidade_media_chuva_mm,
  qtd_horas_chuva_relevante,
  frequencia_chuva_relevante_pct,
  faixa_temperatura,
  nivel_chuva,
  CASE
    WHEN nivel_chuva = 'Alto' THEN 'Chuva'
    WHEN faixa_temperatura IN ('Quente', 'Muito quente') THEN 'Calor'
    WHEN faixa_temperatura = 'Frio' THEN 'Frio'
    ELSE 'Neutro'
  END AS contexto_dooh_sugerido,
  periodo_inicio,
  periodo_fim,
  current_timestamp() AS gold_processado_em
FROM classificado;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Documentação das colunas (Unity Catalog)

-- COMMAND ----------

ALTER TABLE gold.clima_indicadores ALTER COLUMN cidade_codigo COMMENT 'Código da cidade';
ALTER TABLE gold.clima_indicadores ALTER COLUMN cidade_nome COMMENT 'Nome da cidade';
ALTER TABLE gold.clima_indicadores ALTER COLUMN uf COMMENT 'Unidade federativa';
ALTER TABLE gold.clima_indicadores ALTER COLUMN dia_semana_num COMMENT 'Dia da semana ISO-8601: 1 = segunda-feira ... 7 = domingo';
ALTER TABLE gold.clima_indicadores ALTER COLUMN dia_semana_nome COMMENT 'Nome do dia da semana';
ALTER TABLE gold.clima_indicadores ALTER COLUMN hora COMMENT 'Hora local do dia (0-23)';
ALTER TABLE gold.clima_indicadores ALTER COLUMN fim_de_semana COMMENT 'Verdadeiro para sábado e domingo';
ALTER TABLE gold.clima_indicadores ALTER COLUMN qtd_observacoes COMMENT 'Quantidade de horas observadas na combinação cidade x dia da semana x hora';
ALTER TABLE gold.clima_indicadores ALTER COLUMN temperatura_media_c COMMENT 'Temperatura média (°C)';
ALTER TABLE gold.clima_indicadores ALTER COLUMN temperatura_min_c COMMENT 'Temperatura mínima observada (°C)';
ALTER TABLE gold.clima_indicadores ALTER COLUMN temperatura_max_c COMMENT 'Temperatura máxima observada (°C)';
ALTER TABLE gold.clima_indicadores ALTER COLUMN precipitacao_media_mm COMMENT 'Precipitação média por hora, incluindo horas sem chuva (mm)';
ALTER TABLE gold.clima_indicadores ALTER COLUMN precipitacao_acumulada_mm COMMENT 'Precipitação acumulada no período 2021-2025 para a combinação (mm)';
ALTER TABLE gold.clima_indicadores ALTER COLUMN qtd_horas_com_chuva COMMENT 'Horas com precipitação > 0 mm';
ALTER TABLE gold.clima_indicadores ALTER COLUMN frequencia_chuva_pct COMMENT 'Percentual de horas com chuva naquela hora: frequência histórica observada em 2021-2025, não é previsão nem probabilidade futura';
ALTER TABLE gold.clima_indicadores ALTER COLUMN intensidade_media_chuva_mm COMMENT 'Precipitação média considerando apenas horas com chuva (mm)';
ALTER TABLE gold.clima_indicadores ALTER COLUMN qtd_horas_chuva_relevante COMMENT 'Horas com precipitação >= 1,0 mm (chuva perceptível)';
ALTER TABLE gold.clima_indicadores ALTER COLUMN frequencia_chuva_relevante_pct COMMENT 'Percentual de horas com precipitação >= 1,0 mm';
ALTER TABLE gold.clima_indicadores ALTER COLUMN faixa_temperatura COMMENT 'Classe pela temperatura média: Frio <18, Ameno 18-24, Quente 24-28, Muito quente >=28 °C (critério do projeto)';
ALTER TABLE gold.clima_indicadores ALTER COLUMN nivel_chuva COMMENT 'Classe pela frequência de chuva relevante (>= 1 mm): Baixo <3%, Moderado 3-6%, Alto >=6% (critério do projeto)';
ALTER TABLE gold.clima_indicadores ALTER COLUMN contexto_dooh_sugerido COMMENT 'Contexto criativo sugerido: Chuva > Calor > Frio > Neutro. Indicação de oportunidade, não de resultado';
ALTER TABLE gold.clima_indicadores ALTER COLUMN periodo_inicio COMMENT 'Primeira data considerada';
ALTER TABLE gold.clima_indicadores ALTER COLUMN periodo_fim COMMENT 'Última data considerada';
ALTER TABLE gold.clima_indicadores ALTER COLUMN gold_processado_em COMMENT 'Momento de criação da tabela Gold';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Conferência Gold × Silver
-- MAGIC Cada `assert_true` interrompe o notebook (e o Job) se a reconciliação falhar.

-- COMMAND ----------

SELECT
  assert_true(COUNT(*) = 12 * 7 * 24, 'Gold deve ter 2016 linhas (12 cidades x 7 dias x 24 horas)')                 AS linhas_ok,
  assert_true(SUM(qtd_observacoes) = (SELECT COUNT(*) FROM silver.clima_horaria), 'Observações Gold <> Silver')    AS observacoes_ok,
  assert_true(ABS(SUM(precipitacao_acumulada_mm) - (SELECT SUM(precipitacao_mm) FROM silver.clima_horaria)) < 1,
              'Precipitação acumulada Gold <> Silver')                                                             AS precipitacao_ok,
  assert_true(MIN(temperatura_min_c) = (SELECT MIN(temperatura_c) FROM silver.clima_horaria), 'Mínima Gold <> Silver') AS minima_ok,
  assert_true(MAX(temperatura_max_c) = (SELECT MAX(temperatura_c) FROM silver.clima_horaria), 'Máxima Gold <> Silver') AS maxima_ok
FROM gold.clima_indicadores;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Exemplos de leitura para o negócio

-- COMMAND ----------

-- Janelas com maior frequência histórica observada de chuva relevante (>= 1 mm) em 2021-2025, por cidade (top 3 por cidade).
SELECT cidade_nome, dia_semana_nome, hora, frequencia_chuva_relevante_pct, frequencia_chuva_pct, intensidade_media_chuva_mm, temperatura_media_c
FROM gold.clima_indicadores
QUALIFY ROW_NUMBER() OVER (PARTITION BY cidade_codigo ORDER BY frequencia_chuva_relevante_pct DESC, hora) <= 3
ORDER BY cidade_nome, frequencia_chuva_relevante_pct DESC;

-- COMMAND ----------

-- Distribuição dos contextos sugeridos por cidade (horas da semana em cada contexto).
SELECT cidade_nome, contexto_dooh_sugerido, COUNT(*) AS horas_da_semana
FROM gold.clima_indicadores
GROUP BY cidade_nome, contexto_dooh_sugerido
ORDER BY cidade_nome, horas_da_semana DESC;
