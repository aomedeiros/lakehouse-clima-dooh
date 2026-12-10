# Como contribuir

## Padrão de mensagens de commit

Este repositório segue o padrão [Conventional Commits 1.0.0](https://www.conventionalcommits.org/pt-br/v1.0.0/).

```
tipo(escopo): descrição

[corpo opcional]

[rodapé opcional]
```

### Tipos

| Tipo | Quando usar |
|---|---|
| `feat` | Nova funcionalidade (por exemplo, uma nova camada, tabela ou métrica) |
| `fix` | Correção de erro |
| `docs` | Somente documentação |
| `test` | Criação ou ajuste de testes |
| `refactor` | Mudança de código sem alteração de comportamento |
| `chore` | Manutenção e configuração do repositório |
| `build` | Dependências e processo de build (`pyproject.toml`, `uv.lock`) |
| `ci` | Integração e automação contínua |

### Escopos do projeto

O escopo é opcional, mas recomendado. Use o da parte do projeto afetada:

| Escopo | Parte do projeto |
|---|---|
| `landing` | Extração da API e volume Landing (`01_extract_clima`) |
| `bronze` | Ingestão Bronze (`02_bronze_clima`) |
| `silver` | Silver e regras de qualidade (`03_silver_clima`, `src/clima_dooh/qualidade.py`) |
| `gold` | Indicadores Gold (`04_gold_clima.sql`) |
| `job` | Definição do Job (`resources/`) e validação (`05_validacao_clima`) |
| `bundle` | Configuração do Asset Bundle (`databricks.yml`) |
| `readme` | `README.md` |
| `contributing` | `CONTRIBUTING.md` e `.gitmessage` |
| `deps` | Dependências |

O escopo indica **onde** está a mudança, e o tipo indica **o que** ela é. Por isso não existem os escopos `docs` e `tests`, que repetiriam o tipo:

- testes de uma camada usam o escopo da camada (`test(gold): ...`);
- documentação da pasta `docs/` usa o escopo da camada documentada (`docs(silver): ...`) ou nenhum escopo (`docs: ...`).

### Regras

- A descrição usa verbo no presente: "adiciona", "corrige", "atualiza".
- A descrição começa com letra minúscula e não termina com ponto. Siglas e nomes próprios mantêm a grafia correta (JSON, SQL, MERGE, Databricks, Open-Meteo).
- O cabeçalho tem no máximo 72 caracteres.
- Cada commit deve conter uma única mudança lógica.
- Não use mensagens genéricas como "ajustes", "alterações" ou "finalização".
- Use o corpo, depois de uma linha em branco, para explicar o motivo da mudança quando ele não for óbvio.
- Mudanças incompatíveis levam `!` depois do tipo/escopo (por exemplo, `feat(gold)!: ...`) ou o rodapé `BREAKING CHANGE: <descrição>`.
- Referências a issues vão no rodapé: `Refs: #<issue>`.

### Exemplos

```
feat(silver): implementa regras de qualidade
fix(bronze): corrige leitura dos arquivos JSON
docs(readme): atualiza instruções de execução
test(gold): adiciona testes dos indicadores
build(deps): atualiza versão do duckdb
chore: atualiza .gitignore
```

### Modelo de mensagem

O arquivo `.gitmessage`, na raiz do repositório, traz um lembrete do padrão no editor do `git commit`. Para ativá-lo **apenas neste repositório**, use o comando do seu terminal. Os dois localizam a raiz do repositório com `git rev-parse --show-toplevel` e funcionam a partir de qualquer pasta do projeto.

**PowerShell:**

```powershell
git config --local commit.template "$(git rev-parse --show-toplevel)/.gitmessage"
```

**Git Bash (e também bash ou zsh no Linux e no macOS):**

```bash
git config --local commit.template "$(git rev-parse --show-toplevel)/.gitmessage"
```

A sintaxe é a mesma nos dois shells, e o comando grava o caminho absoluto do arquivo na configuração local. Para conferir:

```bash
git config --local --get commit.template
```

O modelo aparece quando o `git commit` abre o editor. Ele não é exibido quando a mensagem é passada com `git commit -m`.

## Antes de commitar

Rode os testes locais:

```bash
uv run --group dev pytest
```

É preciso ter o [uv](https://docs.astral.sh/uv/) instalado, em uma versão compatível com os grupos de dependências (`[dependency-groups]`) declarados no `pyproject.toml`.
