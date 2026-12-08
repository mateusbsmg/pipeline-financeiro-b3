# Roteiro do Pitch — Pipeline Financeiro B3

Duração alvo: 5–10 minutos. Estrutura em três blocos (início, meio, fim). Fale naturalmente a
partir dos pontos abaixo — não precisa decorar frase por frase.

---

## Início (~1–1,5 min) — o problema

- "Cotações de ativos da B3 mudam a cada poucos minutos. Para saber se um ativo está
  sobrecomprado, ou se o preço rompeu uma banda de Bollinger, não dá pra calcular isso na mão, a
  tempo, de forma confiável — isso precisa ser **automatizado** e **orquestrado**: buscar o dado,
  calcular o indicador, guardar o histórico sem duplicar, e avisar quando algo relevante acontece."
- "Esse é o problema que esse projeto resolve: um pipeline financeiro que busca cotações,
  calcula indicadores técnicos (médias móveis, RSI, Bollinger Bands), persiste o histórico de
  forma idempotente e dispara alertas."
- Contextualizar o tema escolhido (Pipeline Financeiro, um dos temas sugeridos no trabalho final).

## Meio (~6–7 min) — arquitetura, decisões técnicas e demonstração

**Arquitetura (use o diagrama do README):**
- Três serviços, tudo sobe com `docker compose up`: a API fake de cotações, o servidor do
  Prefect (orquestração + observabilidade) e o pipeline em si.
- Explicar o papel de cada um, citando os termos da disciplina: **orquestrador** (Prefect) coordena
  a execução de **tasks** dentro de um **flow** — diferente de automação pura, que seria só uma
  tarefa isolada rodando sozinha.

**Decisões técnicas (citar o "porquê", não só o "o quê" — isso é o que o enunciado pede):**
- "Escolhi Prefect e não Airflow porque já tinha domínio da ferramenta de exercícios anteriores, e
  a API em Python facilita testar retry e idempotência direto no código; a UI do próprio Prefect
  já cobre o requisito de observabilidade."
- "A fonte de dados é uma API própria, alimentada por histórico real exportado do MetaTrader, em
  vez de consumir uma API pública ao vivo — porque as APIs gratuitas de B3 têm cota mensal
  incompatível com testar o pipeline repetidamente. Isso também me deu controle para **injetar
  falhas de propósito** e testar a resiliência de verdade."
- "A estratégia de **idempotência** usa upsert pela chave ticker+timestamp — reprocessar o mesmo
  candle nunca duplica linha, só atualiza o valor se mudou."
- "Persistência em SQLite, não Postgres, para manter a stack simples — um serviço a menos no
  compose, mantendo o foco na orquestração, não na infraestrutura de dados."

**Demonstração ao vivo (gravação de tela):**
1. Rodar `docker compose up --build` do zero e mostrar os 3 serviços subindo.
2. Abrir a UI do Prefect (`localhost:4200`) e mostrar o flow `pipeline-financeiro-b3` com
   execuções agendadas e uma `Completed`, clicando para mostrar os logs de cada task.
3. Disparar uma falha de propósito (`curl -X POST .../admin/fault ...` com `rate: 1, types:
   ["500"]`) e mostrar, nos logs do Prefect, o retry acontecendo (1/3, 2/3, 3/3) — a prova de que
   a resiliência não é só configurada, é testada.
4. Mostrar um alerta sendo gerado (consultar a tabela `alerts` via
   `docker compose exec pipeline python -c "..."`, como no README).

## Fim (~1 min) — recapitulação

- Recapitular os 6 requisitos mínimos atendidos: **agendamento** (flow.serve com intervalo),
  **resiliência** (retry + fault injection testados), **idempotência** (upsert comprovado),
  **modularidade** (5 tasks independentes), **persistência** (SQLite em volume), **observabilidade**
  (UI do Prefect).
- "O código completo, a documentação e este vídeo estão no repositório [link do GitHub]."
- Encerrar.
