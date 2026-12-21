# Pipeline de Câmbio PTAX — Databricks (Arquitetura Medalhão)

Pipeline de dados end-to-end no Databricks Free Edition que coleta as cotações oficiais de câmbio do Banco Central do Brasil (PTAX), organiza os dados em camadas Bronze, Silver e Gold no Unity Catalog e entrega tabelas analíticas para responder perguntas de negócio sobre o comportamento das moedas frente ao real.

## 1. Problema de negócio

Empresas que importam, exportam ou têm custos em moeda estrangeira precisam acompanhar o câmbio para decidir quando comprar moeda e quanto risco estão correndo. Este projeto responde quatro perguntas:

1. Quanto cada moeda subiu ou caiu frente ao real em cada mês?
2. Quais moedas mais se valorizaram e mais se desvalorizaram em cada ano?
3. Quais moedas oscilam mais (volatilidade) e em que períodos?
4. Qual moeda é mais barata de negociar (menor spread entre compra e venda)?

## 2. Fonte de dados: API PTAX do Banco Central (Olinda)

API REST pública, sem autenticação, que segue o padrão OData.

| Endpoint | Papel no projeto | Conteúdo |
|---|---|---|
| `Moedas` | dimensão (cadastro) | símbolo, nome e tipo de paridade das 10 moedas |
| `CotacaoMoedaPeriodo` | eventos (fatos) | cotação de compra e venda em reais, paridade com o dólar, data/hora e tipo de boletim |

Particularidades tratadas no pipeline:

- **Paginação OData** com `$top` e `$skip`, ordenada por `dataHoraCotacao`.
- **Recorte por período**: datas no formato `MM-DD-AAAA`, entre aspas simples (`@dataInicial='12-01-2026'`).
- **Cinco boletins por dia útil** (abertura, três intermediários e fechamento); dias de meio expediente têm menos.
- **A resposta de cotações não traz o código da moeda.** A ingestão grava um arquivo por moeda com o símbolo no nome, e a Silver deriva a moeda a partir do caminho do arquivo.

## 3. Arquitetura

```mermaid
flowchart LR
    API[API PTAX<br/>Banco Central] -->|Python + requests<br/>retry e paginação| L[Landing<br/>Volume UC<br/>JSON por entidade/ano/mes/dia]
    L -->|Auto Loader| B[Bronze<br/>Delta<br/>dados brutos + auditoria]
    B -->|PySpark<br/>tipagem, limpeza, dedup| S[Silver<br/>Delta<br/>MERGE idempotente]
    S -->|PySpark| G[Gold<br/>Delta<br/>modelo estrela + agregadas]
    G --> Q[Consultas SQL<br/>4 perguntas de negócio]
```

| Camada | Onde fica | Responsabilidade |
|---|---|---|
| Landing | Volume `bcb_cambio.landing.arquivos` | JSON originais da API, organizados por entidade e data de extração |
| Bronze | schema `bcb_cambio.bronze` | carga fiel dos JSON em Delta, com `_ingerido_em` e `_arquivo_origem` |
| Silver | schema `bcb_cambio.silver` | tipagem, snake_case, regras de qualidade, deduplicação e upsert (MERGE) |
| Gold | schema `bcb_cambio.gold` | modelo estrela e tabelas agregadas, com descrições no Unity Catalog |

Orquestração: Databricks Workflow `pipeline_bcb_cambio`, com cinco tarefas encadeadas e execução agendada de segunda a sexta às 19h (horário de Brasília).

## 4. Estrutura do repositório

```
Desafio_FT03_Parte2/
├── notebooks/
│   ├── 00_setup               cria catálogo, schemas e volume; testa a conexão com a API
│   ├── 01_ingestao            widgets de período, chamada à API e gravação na landing
│   ├── 02_bronze              Auto Loader: landing → tabelas Bronze
│   ├── 03_silver              limpeza, deduplicação e MERGE nas tabelas Silver
│   ├── 04_gold                dimensões, fato, agregadas e documentação no catálogo
│   ├── 05_perguntas_negocio   consultas SQL que respondem às 4 perguntas
│   ├── 06_manutencao          OPTIMIZE e VACUUM das tabelas Delta
│   └── 07_time_travel         demonstração de histórico, time travel e RESTORE
├── src/
│   ├── bcb_api.py             cliente HTTP com retry, backoff e paginação
│   ├── landing.py             gravação dos JSON no volume
│   ├── bronze.py              leitura incremental com Auto Loader
│   ├── silver.py              transformações, qualidade e MERGE
│   ├── gold.py                construção das tabelas analíticas
│   ├── documentacao.py        descrições de tabelas e colunas da Gold
│   └── manutencao.py          rotinas de OPTIMIZE e VACUUM
├── docs/evidencias/           prints do Job, histórico Delta e catálogo
└── README.md
```


## 5. Camadas e transformações

### Bronze
- Leitura incremental com **Auto Loader** (`cloudFiles`): cada arquivo da landing é lido uma única vez, controlado por checkpoint.
- Estrutura original preservada, sem regras de negócio.
- Colunas de auditoria: `_ingerido_em` (data e hora da ingestão) e `_arquivo_origem` (caminho do JSON que gerou a linha).
- `_rescued_data` captura campos inesperados vindos da API, sem quebrar a carga.

### Silver
- **Moeda** extraída do nome do arquivo de origem (`regexp_extract`).
- **Tipagem**: `data_hora_cotacao` como timestamp; cotações e paridades como `decimal(18,8)`, para evitar arredondamentos em valores monetários.
- **Padronização**: nomes em snake_case (`cotacaoCompra` → `cotacao_compra`).
- **Qualidade**: descarte de linhas sem moeda, data ou boletim, e de cotações nulas, zeradas ou negativas.
- **Deduplicação** pela chave de negócio `moeda + data_hora_cotacao + tipo_boletim`, mantendo a ingestão mais recente.
- **Upsert (MERGE)**: atualiza o que mudou e insere apenas o que é novo; reexecuções não geram duplicidade.

### Gold
Recalculada por completo a cada execução (`overwrite`), pois o volume é pequeno e as métricas agregadas (variação mensal, ranking anual) dependem do histórico. As versões anteriores ficam disponíveis via time travel.

## 6. Modelo de dados da Gold

```mermaid
erDiagram
    dim_moeda ||--o{ fato_cotacao_diaria : moeda
    dim_data ||--o{ fato_cotacao_diaria : data
    fato_cotacao_diaria ||--o{ agg_moeda_mensal : "resume por mês"
    fato_cotacao_diaria ||--o{ ranking_moeda_anual : "resume por ano"

    dim_moeda {
        string moeda PK
        string nome_moeda
        string tipo_moeda
    }
    dim_data {
        date data PK
        int ano
        int mes
        int trimestre
        string ano_mes
        int dia_semana
        boolean fim_de_semana
    }
    fato_cotacao_diaria {
        string moeda FK
        date data FK
        decimal fechamento_compra
        decimal fechamento_venda
        decimal spread
        decimal spread_pct
        decimal variacao_diaria_pct
        bigint qtd_boletins
    }
    agg_moeda_mensal {
        string moeda
        string ano_mes
        decimal fechamento_mes
        decimal variacao_mensal_pct
        double volatilidade_pct
        decimal spread_medio_pct
        bigint dias_com_cotacao
    }
    ranking_moeda_anual {
        string moeda
        int ano
        decimal variacao_ano_pct
        int posicao
    }
```

| Tabela | Granularidade | Regra principal |
|---|---|---|
| `dim_moeda` | 1 linha por moeda | cadastro sem colunas técnicas |
| `dim_data` | 1 linha por dia do calendário | gerada com `sequence` + `explode`, inclui fins de semana e feriados |
| `fato_cotacao_diaria` | 1 linha por moeda e dia útil | cotação do dia = **último boletim de fechamento**; variação calculada com `lag` |
| `agg_moeda_mensal` | 1 linha por moeda e mês | fechamento do último dia útil, volatilidade = desvio padrão das variações diárias |
| `ranking_moeda_anual` | 1 linha por moeda e ano | variação entre o primeiro e o último fechamento do ano, posição com `rank` |

Todas as tabelas e colunas principais da Gold têm descrição no Unity Catalog (`COMMENT`).

## 7. Respostas às perguntas de negócio

Consultas completas em `notebooks/05_perguntas_negocio`. Todas cruzam a fato ou as agregadas com a `dim_moeda`.

| Pergunta | Principal resultado |
|---|---|
| 1. Variação mensal | O dólar caiu 1,8% em março/2025 e 1,4% em abril/2025 frente ao real |
| 2. Ranking anual | 2025: coroa sueca em 1º (+7,2%) e dólar em último (−11,4%). 2026 (até dezembro): dólar em 1º (+6,1%) e coroa sueca em último (−7,4%) |
| 3. Volatilidade | **Todas as moedas** tiveram o pico de volatilidade em **outubro/2026**. Como as cotações são em reais, o movimento conjunto indica um choque no próprio real, coincidindo com o período eleitoral no Brasil |
| 4. Spread | O dólar tem o menor spread percentual (0,011%) e a coroa norueguesa o maior (0,085%): moedas mais negociadas são mais baratas de trocar |

O spread também é calculado em **percentual da cotação**. Em reais absolutos, o iene parecia ter o menor spread apenas por ter valor unitário baixo; em percentual, a comparação entre moedas fica correta.

## 8. Qualidade de dados

| Verificação | Resultado | Tratamento |
|---|---|---|
| Registros inválidos (sem chave ou cotação ≤ 0) | nenhum na carga atual | regra mantida como proteção |
| Duplicatas entre cargas (janela de reprocessamento) | mesmas cotações repetidas em várias cargas da Bronze | removidas na Silver pela chave de negócio |
| Dias com menos de 5 boletins | Quartas-feiras de Cinzas, 24/12 e 31/12 | comportamento esperado do mercado (meio expediente) |
| Dia com 6 boletins (23/04/2025) | dois fechamentos republicados pela fonte, com valores iguais | mantidos na Silver; a Gold usa o último fechamento do dia |

Os notebooks apenas orquestram; a lógica fica em `src/` e é reaproveitada entre notebooks.

## 9. Carga incremental e idempotência

| Etapa | Estratégia |
|---|---|
| Ingestão | Modo `incremental` busca uma **janela deslizante de N dias** (padrão 7) até a data fim. O modo `full` busca desde 01/01/2025. |
| Bronze | Auto Loader com checkpoint: cada arquivo da landing entra uma única vez. |
| Silver | `MERGE` pela chave de negócio: atualiza registros existentes mais recentes e insere apenas os novos. |
| Gold | Recalculada a partir da Silver com `overwrite`. |

A sobreposição de dias entre execuções é intencional:

- corrige dias que foram extraídos incompletos (por exemplo, uma carga feita antes do fechamento do dia);
- recupera execuções que falharam, sem intervenção manual.

A Silver garante que essa repetição não vira duplicata. Evidência: duas execuções seguidas do `MERGE` processaram 24.370 linhas de origem com **0 inserções e 0 atualizações** (`DESCRIBE HISTORY`).

## 10. Recursos do Delta Lake

- **Histórico e versionamento:** `DESCRIBE HISTORY` registra cada operação (CREATE, MERGE, UPDATE, OPTIMIZE, RESTORE) com suas métricas.
- **Time travel:** `notebooks/07_time_travel` faz uma atualização controlada na Silver, compara o valor atual com a versão anterior (`VERSION AS OF`) e desfaz a alteração com `RESTORE`.
- **OPTIMIZE:** compacta arquivos pequenos. Executado diariamente em todas as tabelas; a Bronze de cotações, por exemplo, passou de 2 para 1 arquivo.
- **VACUUM:** remove arquivos fora da versão atual com mais de **7 dias** (`RETAIN 168 HOURS`). Esse é o limite para consultas de time travel.

## 11. Orquestração

Workflow `pipeline_bcb_cambio`:

```
ingestao → bronze → silver → gold → manutencao
```

- Cada tarefa só executa se a anterior terminar com sucesso (**Run if dependencies: All succeeded**), o que impede que a Gold seja recalculada sobre dados incompletos.
- **Parâmetros do Job** (`modo_carga`, `janela_dias`, `data_fim`) são entregues aos widgets do notebook de ingestão e podem ser alterados a cada execução.
- **Repasse entre tarefas:** a ingestão publica o período processado com `dbutils.jobs.taskValues.set`, e a Gold lê o valor com `taskValues.get` para registrá-lo no log.
- **Agendamento:** `0 0 19 ? * MON-FRI` (America/Sao_Paulo), depois da publicação do fechamento do dia pelo BCB. Fins de semana não têm cotação.

### Evidências

| Evidência | Arquivo |
|---|---|
| DAG das tarefas | `docs/evidencias/job_dag.png` |
| Histórico de execuções (falhas corrigidas e execução agendada com sucesso) | `docs/evidencias/job_execucoes.png` |
| Histórico do MERGE com 0 inserções na reexecução | `docs/evidencias/merge_historico.png` |
| Descrições da Gold no Unity Catalog | `docs/evidencias/catalogo_comentarios.png` |

## 12. Como executar

1. Clonar este repositório como **Git folder** no Databricks (Workspace → Create → Git folder).
2. Executar `notebooks/00_setup` para criar o catálogo `bcb_cambio`, os schemas e o volume e testar a conexão com a API.
3. Executar `notebooks/01_ingestao` com `modo_carga = full` para a carga histórica inicial.
4. Executar, em ordem, `02_bronze`, `03_silver` e `04_gold`.
5. Criar o Job com as tarefas da seção 11 (o agendamento usa `modo_carga = incremental`).
6. Consultar os resultados em `05_perguntas_negocio`.

A API PTAX é pública e não exige credenciais; nenhuma chave é armazenada no repositório.

## 13. Decisões técnicas

| Decisão | Motivo |
|---|---|
| API PTAX do BCB | Pública, estável, sem chave, com duas entidades relacionadas, JSON aninhado e recorte por período |
| Lógica em `src/` e notebooks como orquestradores | Reaproveitamento entre notebooks e código testável |
| Retry com backoff exponencial apenas para 429 e 5xx | Falhas temporárias são repetidas; erros definitivos (4xx) param a execução com mensagem clara |
| Landing com um arquivo por moeda | A API não retorna a moeda na resposta; o nome do arquivo preserva essa informação sem alterar o conteúdo original |
| Auto Loader na Bronze | Ingestão incremental de arquivos sem reprocessamento, controlada por checkpoint |
| `decimal(18,8)` para valores | Precisão exata em valores monetários |
| Fuso America/Sao_Paulo na sessão Spark | As datas de cotação e de extração correspondem ao dia em Brasília |
| Último fechamento como cotação do dia | Padrão de mercado, e resolve dias com fechamento republicado |
| Gold com `overwrite` | Volume pequeno e métricas que dependem do histórico completo |
| Spread em percentual | Torna comparáveis moedas de valores unitários muito diferentes |

## 14. Melhorias futuras

- Tornar a Gold incremental (recalcular só os meses afetados pela janela), caso o volume cresça.
- Adicionar testes automatizados para as funções de `src/`.
- Criar alertas do Job (e-mail em caso de falha).
- Publicar um dashboard AI/BI sobre as tabelas Gold.
- Adicionar uma tabela de auditoria com contagens por execução e camada.