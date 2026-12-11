# Lakehouse Clima DOOH

Lakehouse de dados climáticos históricos em **Databricks**, com **arquitetura Medallion** (Landing → Bronze → Silver → Gold), aplicado ao planejamento de campanhas de **DOOH (Digital Out of Home)** contextualizadas pelo clima.

Projeto de pós-graduação em Engenharia de Dados, desenvolvido no **Databricks Free Edition** (compute serverless), com Unity Catalog, Auto Loader, Delta Lake, Databricks Asset Bundles e Jobs.

---

## Problema de negócio

Campanhas DOOH podem trocar a mensagem conforme o contexto: um anúncio de guarda-chuva quando chove, de bebida gelada quando faz calor. Para **planejar e vender** essas ativações, é preciso saber **onde e quando** cada condição climática costuma acontecer.

### Pergunta de negócio

> **Quais são os padrões históricos de precipitação e temperatura, por cidade, dia da semana e horário, nas 12 cidades selecionadas, e como esses padrões podem apoiar o planejamento comercial e a ativação de campanhas DOOH contextualizadas pelas condições climáticas?**

### Objetivo

Construir uma base confiável, reprodutível e documentada que responda à pergunta com indicadores por **cidade × dia da semana × hora**, e que sirva de insumo para planejamento comercial.

> **Limite de interpretação:** os dados climáticos apontam **oportunidades de contextualização**. Eles **não medem nem comprovam audiência, impacto ou receita** de campanhas.

---

## Fonte de dados

| Item | Valor |
|---|---|
| API | [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api), endpoint `https://archive-api.open-meteo.com/v1/archive` (sem chave de acesso) |
| Variáveis horárias | `temperature_2m` (°C, a 2 m do solo) e `precipitation` (mm na hora) |
| Período | 01/01/2021 a 31/12/2025 (5 anos, 43.824 horas por cidade) |
| Fuso | Horário local de cada cidade (`America/Sao_Paulo`; Manaus em `America/Manaus`) |
| Licença dos dados | CC BY 4.0, Open-Meteo.com |

### Cidades (12)

Rio de Janeiro (RJ), Belo Horizonte (MG), Osasco (SP), Jundiaí (SP), São Paulo (SP), Recife (PE), Salvador (BA), Porto Alegre (RS), João Pessoa (PB), Fortaleza (CE), Belém (PA) e Manaus (AM).

---

## Arquitetura

```mermaid
flowchart LR
    API["Open-Meteo<br/>Historical API"] -->|"01_extract_clima<br/>(execução única)"| L

    subgraph UC["Unity Catalog · catálogo clima_dooh"]
        L["Landing<br/>Volume bronze.landing<br/>720 JSON originais"]
        B["Bronze<br/>bronze.clima_horaria<br/>525.888 linhas"]
        S["Silver<br/>silver.clima_horaria<br/>525.888 linhas"]
        R["silver.clima_horaria_rejeitados<br/>silver.dq_resultados"]
        G["Gold<br/>gold.clima_indicadores<br/>2.016 linhas"]
        CK[("Volume<br/>bronze.checkpoints")]
    end

    L -->|"Auto Loader<br/>availableNow + MERGE"| B
    CK -.estado.- B
    B -->|"tipagem + calendário<br/>3 regras de qualidade"| S
    S -.reprovados e métricas DQ.-> R
    S -->|"SQL: CREATE OR REPLACE TABLE"| G
    G --> BI["Planejamento comercial<br/>DOOH"]

    subgraph JOB["Job clima_dooh_pipeline (Asset Bundle, serverless)"]
        direction LR
        T1[bronze_autoloader] --> T2[silver] --> T3[gold] --> T4[validacao]
    end
```

| Camada | Objeto | Conteúdo |
|---|---|---|
| Landing | `/Volumes/clima_dooh/bronze/landing` | JSON originais da API, um por cidade/mês, em `cidade=/ano=/mes=` |
| Bronze | `clima_dooh.bronze.clima_horaria` | 1 linha por cidade × hora, valores como na origem + colunas de controle |
| Silver | `clima_dooh.silver.clima_horaria` | Dados tipados, nomes padronizados, calendário local, aprovados em 3 regras de qualidade |
| Gold | `clima_dooh.gold.clima_indicadores` | Indicadores por cidade × dia da semana × hora |

---

## Estrutura do repositório

```
.
├── databricks.yml               # Asset Bundle: nome, variáveis (parâmetros) e target
├── resources/
│   └── clima_dooh_job.yml       # Job parametrizado: bronze -> silver -> gold -> validacao
├── notebooks/
│   ├── 01_extract_clima.py      # Extração da API para a Landing (execução única, fora do Job)
│   ├── 02_bronze_clima.py       # Bronze: Auto Loader / batch + MERGE idempotente
│   ├── 03_silver_clima.py       # Silver: tipagem, calendário e 3 regras de qualidade
│   ├── 04_gold_clima.sql        # Gold em SQL: indicadores para DOOH
│   └── 05_validacao_clima.py    # Testes de integridade sobre as tabelas reais
├── src/clima_dooh/
│   ├── config.py                # Cidades, dias da semana, limiares de negócio
│   └── qualidade.py             # As 3 regras de qualidade (fonte única: notebook + testes)
├── tests/                       # Testes locais (pytest + DuckDB)
│   └── fixtures/                # Um JSON real da Landing
├── docs/
│   ├── decisoes_tecnicas.md     # Decisões e justificativas
│   └── dicionario_dados.md      # Dicionário de dados de todas as camadas
├── pyproject.toml / uv.lock     # Dependências dos testes locais
└── README.md
```

---

## Camadas

### Landing

- O notebook `01_extract_clima` chama a API por cidade e mês, valida a quantidade de horas (dias do mês × 24) e grava a **resposta original** no volume.
- Uma auditoria final relê os 720 arquivos e confere a quantidade de registros, o primeiro e o último horário de cada mês e a consistência dos arrays. Resultado: **720 arquivos, 525.888 registros, zero problemas**.
- A extração **não faz parte do Job**: o histórico é fixo, e reexecutá-la regravaria a Landing.

### Bronze (`02_bronze_clima`)

- **Auto Loader** (`cloudFiles`, JSON `multiLine`) com **schema explícito** e `trigger(availableNow=True)`, compatível com serverless. O checkpoint fica no volume `clima_dooh.bronze.checkpoints`.
- `arrays_zip` + `explode` transformam os arrays paralelos de `hourly` em uma linha por hora, sem perder a correspondência entre horário, temperatura e precipitação.
- A cidade é extraída do caminho do arquivo, porque o JSON não a contém.
- **Colunas de controle:** `source_file`, `source_file_modification_time` e `ingest_timestamp`. Campos fora do schema vão para `_rescued_data`.
- **Idempotência em duas camadas:** o checkpoint do Auto Loader e um `MERGE` que só insere, pela chave `(cidade, hourly_time)`.
- **Modo `batch` alternativo** (parâmetro `modo_ingestao`), que não precisa de checkpoint.

### Silver (`03_silver_clima`)

- **Contrato de entrada:** o notebook falha se faltar alguma coluna esperada na Bronze.
- **Tipagem:**
  - `data_hora_local` (`TIMESTAMP_NTZ`, horário de parede da cidade) e `data_hora_utc` (`TIMESTAMP`).
  - Temperatura e precipitação em `DOUBLE`.
- **Calendário local:** `data`, `ano`, `mes`, `dia`, `hora`, `dia_semana_num` (ISO, 1 = segunda), `dia_semana_nome` e `fim_de_semana`.
- **Nomes padronizados** em português (`snake_case`), com nome e UF da cidade.
- **Documentação:** DDL explícita, com `NOT NULL` nas colunas-chave e comentários em todas as colunas.
- **Rastreabilidade:** `bronze_source_file` e `bronze_ingest_timestamp`.

### Regras de qualidade de dados (exatamente três)

| Regra | Dimensão | Critério | Aprovados | Reprovados |
|---|---|---|---:|---:|
| `dq01_completude` | Completude | cidade (não vazia), horário convertível, temperatura e precipitação não nulos | 525.888 | 0 |
| `dq02_validade_faixa` | Validade | −20 ≤ temperatura ≤ 50 °C e 0 ≤ precipitação ≤ 200 mm/h | 525.888 | 0 |
| `dq03_unicidade` | Unicidade | um registro por (cidade, horário local); repetições ficam com a ingestão mais antiga | 525.888 | 0 |

- **Destino dos registros:** os aprovados nas três regras vão para a Silver; os reprovados vão para `silver.clima_horaria_rejeitados`, com o resultado de cada regra.
- **Histórico:** cada execução registra avaliados, aprovados e reprovados por regra em `silver.dq_resultados`.
- **Definição única:** as regras estão em `src/clima_dooh/qualidade.py`, e os testes locais as executam com casos que devem ser aprovados e casos que devem ser reprovados.

> A exigência de três regras de qualidade vem do enunciado do professor. A escolha das dimensões (completude, validade e unicidade) e os limites numéricos de temperatura e precipitação são critérios do projeto, adaptados ao contexto climático. As justificativas estão em [docs/decisoes_tecnicas.md](docs/decisoes_tecnicas.md).

### Gold (`04_gold_clima.sql`)

`clima_dooh.gold.clima_indicadores` é criada em **SQL** (`CREATE OR REPLACE TABLE ... AS SELECT`) e tem 1 linha por **cidade × dia da semana × hora**:

| Grupo | Métricas |
|---|---|
| Volume | `qtd_observacoes` |
| Temperatura | `temperatura_media_c`, `temperatura_min_c`, `temperatura_max_c` |
| Precipitação | `precipitacao_media_mm`, `precipitacao_acumulada_mm`, `intensidade_media_chuva_mm` |
| Frequência de chuva | `qtd_horas_com_chuva` e `frequencia_chuva_pct` (> 0 mm); `qtd_horas_chuva_relevante` e `frequencia_chuva_relevante_pct` (≥ 1 mm) |
| Leitura comercial | `faixa_temperatura`, `nivel_chuva`, `contexto_dooh_sugerido` (Chuva › Calor › Frio › Neutro) |

- **Frequências históricas, não previsões:** os percentuais de chuva são a parcela das horas observadas entre 2021 e 2025 em que houve chuva naquela combinação de cidade, dia da semana e hora. Eles descrevem o passado; não são previsões nem probabilidades de chuva futura.
- **Duas frequências de chuva:** a reanálise da Open-Meteo registra muita garoa de 0,1–0,4 mm, e com "> 0" Recife teria chuva em 48% das horas. A classificação comercial usa a chuva **relevante** (≥ 1 mm/h).
- **Critérios do projeto:** as faixas e o contexto sugerido estão documentados e podem ser ajustados.
- **Reconciliação com a Silver:** o notebook confere, com `assert_true`, linhas, observações, precipitação total, mínima e máxima.

**Exemplos de leitura (2021–2025):**

| Cidade | Temp. média | Chuva relevante | Janela mais chuvosa | Horas da semana por contexto (Chuva / Calor / Frio / Neutro) |
|---|---:|---:|---|---|
| Belém | 26,5 °C | 8,3% | Sábado 14h | 97 / 60 / 0 / 11 |
| Manaus | 27,5 °C | 5,3% | Sábado 6h | 59 / 109 / 0 / 0 |
| Porto Alegre | 19,9 °C | 4,8% | Terça 14h | 36 / 7 / 52 / 73 |
| São Paulo | 19,6 °C | 3,7% | Sexta 15h | 27 / 11 / 68 / 62 |
| Fortaleza | 26,9 °C | 3,2% | Quinta 23h | 7 / 161 / 0 / 0 |

---

## Tabelas produzidas

| Tabela | Linhas | Descrição |
|---|---:|---|
| `clima_dooh.bronze.clima_horaria` | 525.888 | Registros horários como na origem + controle |
| `clima_dooh.silver.clima_horaria` | 525.888 | Registros tipados e aprovados nas 3 regras |
| `clima_dooh.silver.clima_horaria_rejeitados` | 0 | Registros reprovados (nenhum nos dados atuais) |
| `clima_dooh.silver.dq_resultados` | 4 por execução | Histórico das regras de qualidade |
| `clima_dooh.gold.clima_indicadores` | 2.016 | Indicadores por cidade × dia da semana × hora |

O detalhamento das colunas está em [docs/dicionario_dados.md](docs/dicionario_dados.md).

---

## Configuração do ambiente

### Pré-requisitos

- Conta no [Databricks Free Edition](https://www.databricks.com/learn/free-edition), ou outro workspace com Unity Catalog e compute serverless.
- [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) **v0.218 ou superior** (este projeto usou a v1.30.0).
  - Windows: `winget install Databricks.DatabricksCLI`
  - macOS/Linux: `brew tap databricks/tap && brew install databricks`
- Git.
- Apenas para os testes locais: [uv](https://docs.astral.sh/uv/) e Python 3.11 ou superior.

### Autenticação

```bash
databricks auth login --host https://<seu-workspace>.cloud.databricks.com
databricks current-user me      # confere a autenticação
```

O login OAuth grava um profile em `~/.databrickscfg`, que fica fora do repositório. Nenhum host, token ou credencial está versionado.

---

## Como reproduzir o projeto

### 1. Clonar

```bash
git clone https://github.com/<seu-usuario>/<repositorio>.git
cd <repositorio>
```

### 2. Criar a estrutura no Unity Catalog

O notebook `01_extract_clima` já cria o catálogo, os schemas e o volume `landing` (`CREATE ... IF NOT EXISTS`). Falta o volume de checkpoint do Auto Loader. Crie-o em um editor SQL ou notebook:

```sql
CREATE CATALOG IF NOT EXISTS clima_dooh;
CREATE SCHEMA  IF NOT EXISTS clima_dooh.bronze;
CREATE SCHEMA  IF NOT EXISTS clima_dooh.silver;
CREATE SCHEMA  IF NOT EXISTS clima_dooh.gold;
CREATE VOLUME  IF NOT EXISTS clima_dooh.bronze.landing;
CREATE VOLUME  IF NOT EXISTS clima_dooh.bronze.checkpoints;
```

### 3. Popular a Landing (uma única vez)

O deploy do bundle (passo 4) também envia o `01_extract_clima` para o workspace. Execute nele:

- células **1 e 2** (estrutura e parâmetros);
- células **3 e 6** (pilotos: importam `requests` e `calendar` e gravam janeiro/2021);
- célula **11** (extração completa com retomada: arquivos já existentes são pulados);
- célula **12** (auditoria; o esperado é 720 arquivos e 525.888 registros).

As demais células (4, 5, 7 a 10) registram validações e pilotos do desenvolvimento e não precisam ser executadas. O notebook foi mantido como executado originalmente.

### 4. Validar, implantar e executar o Job

```bash
databricks bundle validate
databricks bundle deploy
databricks bundle run clima_dooh_pipeline
```

O deploy no target `dev` cria o job **`[dev <usuário>] clima_dooh_pipeline`** e envia os arquivos para `/Workspace/Users/<usuário>/.bundle/clima_dooh_lakehouse/dev/files`.

**Parâmetros do Job** (variáveis do bundle, sobrescrevíveis com `--var` ou na tela *Run now with different parameters*):

| Parâmetro | Padrão | Uso |
|---|---|---|
| `catalogo` | `clima_dooh` | Catálogo de todas as camadas |
| `landing_path` | `/Volumes/clima_dooh/bronze/landing` | Origem dos JSON |
| `checkpoint_path` | `/Volumes/clima_dooh/bronze/checkpoints/clima_horaria` | Checkpoint do Auto Loader |
| `modo_ingestao` | `autoloader` | `autoloader` ou `batch` |

Exemplo de execução em modo batch:

```bash
databricks bundle run clima_dooh_pipeline --params modo_ingestao=batch
```

**Tarefas do Job** (serverless, em sequência):

1. `bronze_autoloader`: ingere apenas arquivos novos da Landing; sem arquivo novo, nada muda.
2. `silver`: recarrega a Silver a partir da Bronze e registra as métricas de qualidade.
3. `gold`: recria a tabela de indicadores em SQL e reconcilia com a Silver.
4. `validacao`: 36 testes de integridade sobre as tabelas reais; qualquer falha interrompe o Job.

O Job pode ser executado quantas vezes for preciso: as execuções repetidas não duplicam nem perdem dados.

### 5. Testes locais

```bash
uv run --group dev pytest
```

São 42 testes, sem Spark e sem acesso ao workspace:

- `test_qualidade.py`: executa as 3 regras de qualidade no DuckDB, com casos que devem ser aprovados e reprovados.
- `test_gold.py`: executa o SELECT da Gold no DuckDB sobre uma Silver sintética e confere cada métrica e cada classificação.
- `test_bronze.py`: valida o schema e a lógica de explode/chave sobre um JSON real da Landing.
- `test_projeto.py`: confere a estrutura dos notebooks e do Job (ordem das tarefas, ausência da extração, serverless, parâmetros) e verifica que não há credenciais no repositório.

---

## Resultados da validação

| Verificação | Resultado |
|---|---|
| Landing | 720 arquivos · 525.888 registros · 0 problemas |
| Bronze (batch, 2 execuções) | 1ª: 525.888 inseridos · 2ª: **0 inseridos** |
| Bronze (Auto Loader, 2 execuções) | 1ª: 720 arquivos lidos (525.888 linhas), 0 inseridos, porque já existiam · 2ª: nenhum arquivo reprocessado |
| Silver | 525.888 aprovados · 0 reprovados · chave única · 12 cidades · 2021-01-01 a 2025-12-31 |
| Gold | 2.016 linhas · soma de observações = Silver · reconciliação de precipitação, mínima e máxima |
| Job (bundle) | Execuções consecutivas com SUCCESS · 36/36 testes de integridade |
| Testes locais | 42/42 aprovados |

---

## Limitações conhecidas

- **O clima não mede audiência.** A Gold apresenta as frequências históricas observadas de cada condição climática (2021–2025), sem previsões nem probabilidades futuras. Ela também não diz quantas pessoas viram um anúncio nem qual foi o resultado.
- **Os dados são de reanálise (modelo), não de estação.** A Open-Meteo Historical usa reanálises com grade de alguns quilômetros: cada cidade é representada por **uma célula da grade**, e cidades vizinhas (São Paulo, Osasco, Jundiaí) têm valores parecidos. A reanálise também tende a registrar muitas horas de garoa leve, por isso existe a métrica de chuva relevante.
- **Histórico fixo (2021–2025).** A extração não está no Job. Para estender o período seria preciso rodar a extração de novo para os meses novos; o Auto Loader foi configurado para ingerir apenas os arquivos ainda não processados (veja a limitação seguinte).
- **Validação do Auto Loader.** O Auto Loader foi testado com os 720 arquivos que já existiam na Landing: a primeira execução registrou os 720 no checkpoint, e a segunda não reprocessou nenhum. Não foi testada a chegada de um arquivo realmente novo durante a execução, então a ingestão incremental de arquivos novos ainda não tem evidência prática.
- **Fluxo de rejeição da Silver.** Os dados atuais não tiveram nenhuma rejeição real: as três regras aprovaram os 525.888 registros. O fluxo de rejeição foi exercitado apenas com casos sintéticos nos testes locais, que executam as regras no DuckDB. A gravação de registros reprovados em `silver.clima_horaria_rejeitados` no Databricks nunca rodou com linhas reais.
- **Restrições do Free Edition:**
  - Só há compute serverless.
  - No Auto Loader, só funcionam o trigger `availableNow` e o modo de listagem de diretório; o modo por notificação de arquivos não está disponível.
  - `cache()`/`persist()` não são suportados.
  - Há cotas de uso diário.
- **Ambiente único (`dev`).** O bundle declara apenas o target de desenvolvimento.
- **Regras de qualidade.** O professor exige três regras de qualidade. A escolha das dimensões e os limites numéricos de temperatura e precipitação são critérios do projeto, justificados em [docs/decisoes_tecnicas.md](docs/decisoes_tecnicas.md).
- **Critérios comerciais.** As faixas de temperatura, os níveis de chuva e o contexto sugerido da Gold são critérios do projeto, para apoiar a leitura comercial, e devem ser calibrados com o time de negócio.

---

## Créditos

- Dados meteorológicos: [Open-Meteo.com](https://open-meteo.com/), licença CC BY 4.0.
- Plataforma: Databricks Free Edition.
