# Decisões técnicas

Registro das escolhas de implementação e dos motivos. Quando algo for uma **decisão do projeto**, e não uma exigência do enunciado, isso está dito.

## Landing

- **Arquivos originais, sem alteração.** A resposta da API é gravada byte a byte (`response.text`), com um arquivo por cidade e mês, em pastas `cidade=/ano=/mes=`.
- **Extração executada uma única vez** pelo notebook `01_extract_clima`, depois auditada: 720 arquivos, 525.888 horas, nenhum problema. Ela **não** faz parte do Job, porque os dados históricos não mudam e uma nova extração regravaria a Landing (`overwrite=True`).

## Bronze

| Decisão | Motivo |
|---|---|
| Auto Loader (`cloudFiles`) com `trigger(availableNow=True)` | Ingestão incremental com controle de arquivos já lidos. `availableNow` é o trigger de streaming suportado em compute serverless |
| Modo `batch` alternativo (parâmetro `modo_ingestao`) | Permite reprocessar sem checkpoint. Foi usado na primeira validação, antes de o volume de checkpoint existir |
| Schema explícito | Os 720 arquivos têm chaves e tipos idênticos. Com schema explícito, os tipos não mudam entre execuções e o `cloudFiles.schemaLocation` não é necessário |
| `_rescued_data` | Nenhum campo inesperado é descartado em silêncio |
| `arrays_zip` + `explode` | Mantém a correspondência posicional entre horário, temperatura e precipitação |
| Cidade extraída do caminho | O JSON não contém a cidade, só latitude e longitude |
| `_metadata.file_path` | `input_file_name()` não é suportado com Unity Catalog nem em serverless |
| Checkpoint **e** `MERGE` insert-only por `(cidade, hourly_time)` | O checkpoint evita reler arquivos. O MERGE garante que não haja duplicatas mesmo se o checkpoint for perdido ou se a execução for em batch |
| Checkpoint em volume próprio (`clima_dooh.bronze.checkpoints`) | Separa o estado de streaming dos dados originais da Landing |
| Nomes e valores como na origem | Renomear e tipar datas é papel da Silver |

A chave `(cidade, hourly_time)` é única porque o Brasil não teve horário de verão entre 2021 e 2025: cada cidade tem um único offset UTC no período.

## Silver

| Decisão | Motivo |
|---|---|
| `data_hora_local` como `TIMESTAMP_NTZ` | O horário da origem é local e sem fuso. NTZ preserva o horário de parede sem conversões |
| `data_hora_utc` calculado com `utc_offset_seconds` | Instante absoluto, útil para cruzar com outras fontes |
| Sessão Spark em UTC | Evita conversões implícitas de fuso nos cálculos |
| `try_to_timestamp` | Em modo ANSI, texto inválido geraria erro; com `try_`, vira NULL e a regra de completude reprova o registro |
| Calendário a partir do horário **local** | O planejamento DOOH acontece no horário da cidade |
| Recarga completa (`INSERT OVERWRITE` na tabela existente) | A Bronze é a fonte da verdade e o volume é pequeno (525 mil linhas). O resultado é determinístico, e o schema, os comentários e o histórico Delta são preservados |
| Rejeitados em tabela separada + histórico de DQ | O resultado das regras fica mensurável e auditável, e nenhum registro é perdido |
| Sem `cache()` | `DataFrame.cache/persist` não é suportado em serverless |

### As três regras de qualidade

- **Exigência do enunciado:** o professor exige **três regras de qualidade de dados** na Silver.
- **Dimensões implementadas (decisão do projeto):** completude, validade e unicidade, uma regra por dimensão. As três estão definidas em `src/clima_dooh/qualidade.py`.
- **Limites numéricos (critério do projeto):** as faixas de temperatura e de precipitação da regra de validade foram definidas pelo projeto, adaptadas ao contexto climático das 12 cidades. **Não foram estabelecidas pelo professor.**

| Regra | Dimensão | Critério |
|---|---|---|
| `dq01_completude` | Completude | `cidade_codigo` (não vazio), `data_hora_local`, `temperatura_c` e `precipitacao_mm` não nulos |
| `dq02_validade_faixa` | Validade | −20 ≤ `temperatura_c` ≤ 50 °C e 0 ≤ `precipitacao_mm` ≤ 200 mm |
| `dq03_unicidade` | Unicidade | Um registro por `(cidade_codigo, data_hora_local)`; repetições ficam com a ingestão mais antiga |

As faixas da regra 2 têm folga sobre os recordes brasileiros (cerca de −14 °C e 45 °C), para barrar só valores fisicamente impossíveis ou corrompidos.

## Gold

| Decisão | Motivo |
|---|---|
| Notebook SQL com `CREATE OR REPLACE TABLE ... AS SELECT` | Gold em SQL, como pede o enunciado. Uma tabela derivada, recriada a cada execução, com histórico Delta preservado |
| Comentários com `ALTER TABLE ... ALTER COLUMN ... COMMENT` | Documentação no Unity Catalog compatível com CTAS |
| `CAST(... AS DOUBLE)` nos percentuais | Em Spark SQL o literal `100.0` é DECIMAL. Todas as métricas ficam DOUBLE |
| Duas frequências de chuva (> 0 mm e ≥ 1 mm) | A reanálise da Open-Meteo registra muita garoa (0,1–0,4 mm): com "> 0", Recife aparece com chuva em 48% das horas. A frequência "> 0" fica como indicador bruto, e a classificação comercial usa a chuva relevante (≥ 1 mm) |
| Faixas de temperatura e chuva e o contexto sugerido | **Critério do projeto**, documentado e ajustável |
| `assert_true` na reconciliação Gold × Silver | Uma divergência interrompe o Job |

## Job e Asset Bundle

- **Compute serverless:** o job não declara cluster nenhum, porque serverless é o único compute do Free Edition.
- **Parâmetros de job** (`catalogo`, `landing_path`, `checkpoint_path`, `modo_ingestao`) vêm das variáveis do bundle e chegam aos notebooks como widgets.
- **Fluxo:** `bronze_autoloader → silver → gold → validacao`, com `max_concurrent_runs: 1` para impedir duas execuções simultâneas sobre as mesmas tabelas.
- **Target `dev` em `mode: development`:** o nome do job ganha o prefixo `[dev <usuário>]` e agendamentos ficam pausados. Nenhum agendamento foi declarado, porque o histórico é fixo e o job é disparado sob demanda.
- **Host e credenciais fora do repositório:** vêm do profile da CLI ou de variáveis de ambiente.
- **Módulo `src/clima_dooh`:** é importado pelos notebooks via `sys.path` relativo ao diretório do notebook, que é o mesmo layout no repositório e no deploy do bundle.

## Testes

- **Locais (pytest):** as regras de qualidade e o SELECT da Gold são **executados** no DuckDB, que aceita a mesma sintaxe SQL, com dados sintéticos de resultado conhecido. Também há testes sobre um JSON real da Landing e testes estruturais do Job, do bundle e de segurança.
- **No Databricks:** o notebook `05_validacao_clima`, última tarefa do Job, roda testes de integridade sobre os dados reais e falha o Job em caso de divergência.
