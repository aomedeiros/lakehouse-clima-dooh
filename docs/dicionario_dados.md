# Dicionário de dados

Todas as descrições abaixo também estão registradas como comentários de tabela e de coluna no Unity Catalog.

## Landing — `/Volumes/clima_dooh/bronze/landing`

Arquivos JSON originais da Open-Meteo, um por cidade e mês, sem nenhuma alteração:

```
cidade=<codigo>/ano=<AAAA>/mes=<MM>/open_meteo_<codigo>_<AAAA>-<MM>.json
```

Cada arquivo é **um único objeto JSON**: metadados no topo e arrays paralelos em `hourly`:

```json
{
  "latitude": -23.514938, "longitude": -46.610504, "elevation": 758.0,
  "generationtime_ms": 0.064, "utc_offset_seconds": -10800,
  "timezone": "America/Sao_Paulo", "timezone_abbreviation": "GMT-3",
  "hourly_units": {"time": "iso8601", "temperature_2m": "°C", "precipitation": "mm"},
  "hourly": {
    "time": ["2021-01-01T00:00", "2021-01-01T01:00", "..."],
    "temperature_2m": [19.8, 19.5, "..."],
    "precipitation": [0.3, 0.0, "..."]
  }
}
```

## Bronze — `clima_dooh.bronze.clima_horaria`

1 linha por cidade × hora. Os valores ficam como vieram da origem, e os nomes seguem o caminho no JSON (`hourly.time` → `hourly_time`).

| Coluna | Tipo | Descrição |
|---|---|---|
| `cidade` | STRING | Código da cidade, extraído do caminho `cidade=<codigo>` (o JSON não traz a cidade) |
| `hourly_time` | STRING | Horário local ISO-8601 sem offset (`yyyy-MM-ddTHH:mm`) |
| `hourly_temperature_2m` | DOUBLE | Temperatura a 2 m (°C) |
| `hourly_precipitation` | DOUBLE | Precipitação da hora (mm) |
| `latitude`, `longitude`, `elevation` | DOUBLE | Célula da grade usada pela API |
| `timezone`, `timezone_abbreviation` | STRING | Fuso dos horários |
| `utc_offset_seconds` | BIGINT | Offset do fuso em segundos |
| `generationtime_ms` | DOUBLE | Tempo de geração da resposta na API |
| `unit_time`, `unit_temperature_2m`, `unit_precipitation` | STRING | Unidades informadas pela API |
| `_rescued_data` | STRING | Campos fora do schema esperado (NULL quando o arquivo segue o contrato) |
| `source_file` | STRING | **Controle:** arquivo JSON de origem |
| `source_file_modification_time` | TIMESTAMP | **Controle:** data de modificação do arquivo de origem |
| `ingest_timestamp` | TIMESTAMP | **Controle:** momento da ingestão |

Chave natural: `(cidade, hourly_time)`.

## Silver — `clima_dooh.silver.clima_horaria`

1 linha por cidade × hora local, aprovada nas três regras de qualidade.

| Coluna | Tipo | Descrição |
|---|---|---|
| `cidade_codigo` | STRING NOT NULL | Código da cidade |
| `cidade_nome`, `uf` | STRING | Nome e UF |
| `data_hora_local` | TIMESTAMP_NTZ NOT NULL | Horário de parede da cidade, sem fuso |
| `data_hora_utc` | TIMESTAMP | Instante em UTC (`data_hora_local − utc_offset_segundos`) |
| `data` | DATE | Data local |
| `ano`, `mes`, `dia`, `hora` | INT | Componentes da data e hora locais |
| `dia_semana_num` | INT | ISO-8601: 1 = segunda … 7 = domingo |
| `dia_semana_nome` | STRING | Nome do dia em português |
| `fim_de_semana` | BOOLEAN | Sábado ou domingo |
| `temperatura_c` | DOUBLE NOT NULL | Temperatura a 2 m (°C) |
| `precipitacao_mm` | DOUBLE NOT NULL | Precipitação da hora (mm) |
| `latitude`, `longitude`, `elevacao_m` | DOUBLE | Célula da grade |
| `fuso_horario` | STRING | Fuso IANA |
| `utc_offset_segundos` | INT | Offset do fuso |
| `bronze_source_file` | STRING | **Rastreabilidade:** arquivo de origem na Landing |
| `bronze_ingest_timestamp` | TIMESTAMP | **Rastreabilidade:** ingestão na Bronze |
| `silver_processed_timestamp` | TIMESTAMP | Processamento na Silver |

Tabelas auxiliares:

- `clima_dooh.silver.clima_horaria_rejeitados`: mesmas colunas, mais `dq01_completude`, `dq02_validade_faixa` e `dq03_unicidade` (booleanas), para os registros reprovados.
- `clima_dooh.silver.dq_resultados`: uma linha por regra por execução (`execucao_id`, `executado_em`, `regra`, `dimensao`, `descricao`, `avaliados`, `aprovados`, `reprovados`, `pct_aprovados`). A linha `dq_geral` consolida as três regras.

## Gold — `clima_dooh.gold.clima_indicadores`

1 linha por **cidade × dia da semana × hora local**, ou seja 12 × 7 × 24 = 2.016 linhas, cobrindo 2021–2025.

| Coluna | Tipo | Descrição |
|---|---|---|
| `cidade_codigo`, `cidade_nome`, `uf` | STRING | Cidade |
| `dia_semana_num`, `dia_semana_nome` | INT, STRING | Dia da semana (ISO) |
| `hora` | INT | Hora local (0–23) |
| `fim_de_semana` | BOOLEAN | Sábado ou domingo |
| `qtd_observacoes` | BIGINT | Horas observadas (≈ 261 por combinação) |
| `temperatura_media_c`, `temperatura_min_c`, `temperatura_max_c` | DOUBLE | Média, mínima e máxima (°C) |
| `precipitacao_media_mm` | DOUBLE | Média por hora, incluindo horas secas (mm) |
| `precipitacao_acumulada_mm` | DOUBLE | Soma no período (mm) |
| `qtd_horas_com_chuva` | BIGINT | Horas com precipitação > 0 |
| `frequencia_chuva_pct` | DOUBLE | % de horas com precipitação > 0 |
| `intensidade_media_chuva_mm` | DOUBLE | Média só das horas com chuva (mm) |
| `qtd_horas_chuva_relevante` | BIGINT | Horas com precipitação ≥ 1 mm |
| `frequencia_chuva_relevante_pct` | DOUBLE | % de horas com precipitação ≥ 1 mm |
| `faixa_temperatura` | STRING | Frio < 18 · Ameno 18–24 · Quente 24–28 · Muito quente ≥ 28 °C |
| `nivel_chuva` | STRING | Pela chuva relevante: Baixo < 3% · Moderado 3–6% · Alto ≥ 6% |
| `contexto_dooh_sugerido` | STRING | Chuva (nível Alto) › Calor › Frio › Neutro |
| `periodo_inicio`, `periodo_fim` | DATE | Período coberto |
| `gold_processado_em` | TIMESTAMP | Criação da tabela |

As faixas e o contexto sugerido são **critérios do projeto** para leitura comercial. Eles indicam oportunidades de contextualização, mas não medem audiência, impacto nem receita.
