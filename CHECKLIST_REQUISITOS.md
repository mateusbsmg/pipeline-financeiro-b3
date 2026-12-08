# Checklist de Requisitos — Pipeline Financeiro B3

Rastreabilidade entre `TRABALHO_FINAL_ORQUESTRACAO.pdf` e este projeto.

## Regras de uso das ferramentas (seção 3)

- [x] Orquestrador Airflow ou Prefect → **Prefect** (`pipeline/flow.py`)
- [x] MLflow só se integrado a orquestrador → não utilizado (tema não exige; uso é opcional)
- [x] Dockerizado, roda com `docker compose up` → `docker-compose.yml` (3 serviços), validado com
  build+up completo

## Requisitos mínimos do pipeline (seção 5)

- [x] **Agendamento/trigger** — `flow.serve(interval=INTERVALO_SEGUNDOS)` em `pipeline/flow.py`;
  execução periódica automática, sem disparo manual
- [x] **Resiliência** — `retries=3, retry_delay_seconds=2` na task `buscar_cotacoes`; falhas
  simuladas pela `fake-b3-api` (500, timeout, 429, indisponibilidade, dado malformado) — tabela e
  evidências em `README.md` seção 5 e em `pipeline-financeiro-b3-QA/QA_PLANO_TESTES.md`
- [x] **Idempotência** — upsert por `(ticker, timestamp)` em `persistir_historico`; testado
  rodando o flow duas vezes sobre o mesmo candle (contagem não cresce) e sobre um candle novo
  (cresce o esperado)
- [x] **Modularidade** — 5 tasks independentes: `buscar_cotacoes`, `validar_cotacoes`,
  `calcular_indicadores`, `persistir_historico`, `avaliar_alertas`, mais `gerar_manifest`
- [x] **Persistência** — SQLite em volume nomeado `pipeline_data`, tabelas `candles` e `alerts`
- [x] **Observabilidade** — UI/API do Prefect em `localhost:4200`; confirmado via
  `POST /api/flow_runs/filter` mostrando execuções `COMPLETED` e agendadas, e via prints reais em
  `evidencias/prints/` (dashboard com 36 flow runs / 216 task runs, 100% completas)

## Modo de entrega (seção 6)

- [x] Repositório público no GitHub, com todo o código necessário
- [x] Link postado na plataforma do curso
- [x] Documentação (`README.md`) dentro do repositório, cobrindo: problema/contexto, arquitetura,
  ferramentas e justificativas, instruções de execução, decisões técnicas
- [x] Vídeo de pitch (5–10 min), roteirizado em `PITCH_ROTEIRO.md`, com link e instruções de
  acesso na documentação

## Verificação end-to-end realizada

- [x] `docker compose up --build` sobe os 3 serviços sem passo manual extra
- [x] `fake-b3-api` e `prefect-server` reportam `healthy`
- [x] Flow dispara sozinho (primeira execução automática observada em log, status `Completed`)
- [x] Teste de idempotência (reset de cursor + reexecução) — sem duplicação
- [x] Teste de resiliência (fault injection 500) — retry 1/3, 2/3, 3/3, depois falha registrada
- [x] Teste de dado malformado — rejeitado sem derrubar o flow
