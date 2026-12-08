# Pipeline Financeiro B3 — Trabalho Final de Orquestração de Workflow

Autor: Mateus Barbosa da Silva (matrícula 263592), individual.

## 1. Problema / contexto

Cotações de ativos financeiros mudam a cada poucos minutos, e decisões como "esse ativo está
sobrecomprado?" ou "o preço rompeu a banda de Bollinger?" dependem de indicadores técnicos
(médias móveis, RSI, Bollinger Bands) recalculados sobre o histórico mais recente, de forma
confiável e sem intervenção manual. Fazer isso à mão — ou com um script que alguém lembra de rodar
— não escala e não é auditável. Este projeto automatiza esse ciclo: busca cotações, calcula os
indicadores, persiste o histórico sem duplicar dados mesmo se reprocessado, e dispara alertas
quando uma condição técnica é atingida (RSI em zona de sobrecompra/sobrevenda, preço tocando uma
banda de Bollinger, cruzamento de médias).

## 2. Arquitetura

Três serviços, todos sobem com um único `docker compose up`:

```
                 ┌─────────────────────┐
                 │   prefect-server     │  <- UI/API de orquestração (porta 4200)
                 │  (imagem oficial)    │
                 └──────────▲───────────┘
                             │ registra execuções
                 ┌──────────┴───────────┐        ┌──────────────────┐
                 │      pipeline         │──GET──▶│   fake-b3-api     │
                 │  (flow Prefect, 5     │  HTTP  │  (FastAPI, porta  │
                 │  tasks, serve         │◀───────│  8000)            │
                 │  contínuo)            │        └──────────────────┘
                 └──────────┬───────────┘                │
                             │ SQLite (upsert)            │ histórico real
                             ▼                            │ (CSV, MetaTrader)
                      volume `pipeline_data`        volume de dados da imagem
```

- **`fake-b3-api`** — serve histórico intraday real de 3 ativos da B3 (PETR4, VALE3, ITUB4),
  exportado do MetaTrader 5, um candle por chamada (avançando um cursor interno por ticker).
  Também injeta falhas de propósito (ver seção 5) para que a resiliência do pipeline seja testada
  de verdade, não só configurada.
- **`prefect-server`** — backend de orquestração e observabilidade (UI em `localhost:4200`).
- **`pipeline`** — o flow Prefect (`pipeline-financeiro-b3`), registrado no `prefect-server`,
  rodando continuamente e disparando a cada `INTERVALO_SEGUNDOS` (60s por padrão). Cinco tasks
  encadeadas:
  1. `buscar_cotacoes` — chama a API fake por ticker (retry automático em falha transitória).
  2. `validar_cotacoes` — rejeita cotações com campo ausente/tipo inválido, sem derrubar o flow.
  3. `calcular_indicadores` — SMA(9), SMA(21), RSI(14), Bollinger Bands(20, 2σ), em pandas.
  4. `persistir_historico` — upsert idempotente em SQLite, chave `(ticker, timestamp)`.
  5. `avaliar_alertas` — RSI > 70 / < 30, preço tocando banda de Bollinger, golden cross.

## 3. Ferramentas e justificativas

| Ferramenta | Por quê |
|---|---|
| **Prefect** (não Airflow) | Já dominado em exercícios anteriores da disciplina; API em Python puro facilita testar retry/idempotência via código, e a UI própria já cobre o requisito de observabilidade sem precisar do Airflow. |
| **API fake alimentada por histórico real do MetaTrader** (não uma API pública ao vivo) | As APIs públicas gratuitas de B3 (ex.: Brapi) têm cota mensal restritiva, incompatível com testar o pipeline repetidamente durante o desenvolvimento e a gravação do pitch. Servir dados reais via uma API própria remove esse limite e ainda permite injetar falhas controladas para testar resiliência — sem depender de uma API externa realmente cair no momento certo. |
| **SQLite** (não Postgres) | Mantém a stack enxuta (um serviço a menos no compose), suficiente para o volume de dados do projeto, e é o mesmo padrão já usado em exercícios anteriores da disciplina. |
| **FastAPI** para a API fake | Leve, assíncrona, fácil de containerizar, com validação de schema via Pydantic já usada no endpoint de configuração de falhas. |

## 4. Como rodar

```bash
docker compose up --build
```

Isso sobe os 3 serviços. Depois de alguns segundos:
- UI do Prefect: http://localhost:4200 (mostra o flow `pipeline-financeiro-b3` rodando
  periodicamente, com logs de cada task).
- API fake: http://localhost:8000/health e http://localhost:8000/quote/PETR4.
- O histórico calculado e os alertas ficam no volume `pipeline_data` (arquivo SQLite
  `/data/pipeline.db` dentro do container `pipeline`).

Para inspecionar os dados persistidos:
```bash
docker compose exec pipeline python -c "
import sqlite3
conn = sqlite3.connect('/data/pipeline.db')
print(conn.execute('SELECT COUNT(*) FROM candles').fetchone())
print(conn.execute('SELECT * FROM alerts ORDER BY criado_em DESC LIMIT 5').fetchall())
"
```

Para parar: `docker compose down` (os volumes nomeados preservam o histórico entre subidas; para
limpar tudo, `docker compose down -v`).

## 5. Resiliência — tipos de falha simulados pela API fake

A API fake (`fake-b3-api`) aceita configurar falhas em tempo real, sem reiniciar container:

```bash
curl -X POST http://localhost:8000/admin/fault -H "Content-Type: application/json" \
  -d '{"rate": 0.5, "types": ["500", "timeout", "429", "malformed"]}'
```

| Tipo de falha | Como é simulada | Reação do pipeline |
|---|---|---|
| Erro de servidor (500) | `GET /quote/{ticker}` retorna HTTP 500 | task `buscar_cotacoes` falha, Prefect dispara retry (até 3x, 2s de intervalo) |
| Timeout / lentidão | endpoint dorme além do timeout do cliente | requisição expira do lado do pipeline → retry |
| Rate limit (429) | endpoint retorna 429 com `Retry-After` | tratado como falha transitória → retry |
| Serviço indisponível | `docker compose pause fake-b3-api` | todas as tentativas de retry se esgotam → task falha, flow para com erro registrado (em vez de travar silenciosamente) |
| Dado malformado | endpoint devolve `close: null`, `volume: "texto"` | task `validar_cotacoes` rejeita a cotação e loga o motivo, sem derrubar o flow |
| Dado duplicado | cursor não avança entre duas chamadas (`POST /quote/{ticker}/reset`) | `persistir_historico` não duplica a linha — é o mesmo teste de idempotência da seção 6 |

Essa tabela foi validada manualmente linha por linha durante o desenvolvimento (ver
`pipeline-financeiro-b3-QA/QA_PLANO_TESTES.md`, fora deste repositório).

## 6. Decisões técnicas relevantes

- **Idempotência**: a chave de upsert em `candles` é `(ticker, timestamp)` — não um ID
  sequencial — porque o candle histórico já é unicamente identificado por ativo + instante; isso
  garante que reprocessar o mesmo lote de dados (ex.: depois de uma falha a meio de uma execução)
  nunca duplica uma linha, só atualiza os valores se eles mudarem. Confirmado na prática: resetar
  o cursor da API fake e rodar o flow duas vezes sobre o mesmo candle mantém a contagem de linhas
  igual; rodar sobre um candle novo cresce exatamente o esperado.
- **Falha isolada por registro, não por lote inteiro**: um dado malformado é rejeitado e logado,
  mas não derruba as cotações válidas dos outros tickers na mesma execução — refletindo como um
  pipeline de produção não deve perder um lote inteiro por causa de uma linha ruim.
- **Por que Prefect e não Airflow**: ver seção 3.
- **Por que uma API fake alimentada por dados reais, em vez de consumir uma API pública ao vivo**:
  ver seção 3 — decisão motivada por limite de cota, não por falta de uma API pública existir.

## 7. Evidências de execução

Prints reais de uma subida limpa (`docker compose up --build`), em [`evidencias/prints/`](evidencias/prints/):

| Arquivo | O que mostra |
|---|---|
| `01_docker_compose_ps.png` | os 3 serviços (`fake-b3-api`, `prefect-server`, `pipeline`) no ar e saudáveis |
| `02_pipeline_execucao_completa.png` | log de uma execução completa do flow (as 6 tasks em sequência) |
| `03_prefect_ui_flows.png` | UI do Prefect — flow `pipeline-financeiro-b3` registrado, última e próxima execução |
| `04_prefect_ui_runs.png` | histórico de execuções agendadas automaticamente (`auto-scheduled`), todas `Completed` |
| `05_prefect_ui_detalhe_run.png` | grafo e logs de uma execução, mostrando as 6 tasks (modularidade) |
| `06_alertas_gerados.png` | consulta à tabela `alerts` — `golden_cross` e `rsi_sobrecompra` disparados com dados reais da B3 |
| `07_prefect_ui_dashboard.png` | dashboard do Prefect — 36 flow runs / 216 task runs, 100% completas, 0 falhas |

As evidências de resiliência/idempotência (um print por tipo de falha da tabela da seção 5, mais
os TCs de idempotência) estão em `pipeline-financeiro-b3-QA/evidencias/` — essa pasta é a cópia
de testes propositais e não entra neste repositório (ver seção 5).

## 8. Vídeo (pitch)

Link: `<preencher após a gravação>` — roteiro completo em [`PITCH_ROTEIRO.md`](PITCH_ROTEIRO.md).
Vídeo não listado no YouTube (ou Google Drive com link de visualização aberto) — não requer
permissão adicional para assistir.

## 9. Estrutura do repositório

```
pipeline-financeiro-b3/
  docker-compose.yml
  README.md                    # este arquivo
  CHECKLIST_REQUISITOS.md      # requisitos do PDF x onde cada um é atendido
  PITCH_ROTEIRO.md             # roteiro do vídeo
  fake_api/
    app.py, Dockerfile
    data/{PETR4,VALE3,ITUB4}.csv      # histórico normalizado (consumido pela API)
    data/raw_mt5/{...}.csv            # export bruto original do MetaTrader 5 (provenance)
  pipeline/
    flow.py, Dockerfile, requirements.txt
  scripts/
    converter_mt5_export.py    # normaliza o export bruto do MT5 para o formato usado
    shot.py, shot_dismiss.py   # print da UI do Prefect via Playwright
    term2png.py                # renderiza saida de terminal como PNG
  evidencias/                  # prints/logs de apoio à documentação e ao pitch
```
