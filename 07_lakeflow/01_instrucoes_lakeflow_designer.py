# Databricks notebook source
# MAGIC %md
# MAGIC # Lakeflow Designer — Guia Visual
# MAGIC
# MAGIC ## O que é o Lakeflow Designer?
# MAGIC
# MAGIC O Lakeflow Designer é a interface visual para criação e gestão de pipelines de dados.
# MAGIC Ele permite:
# MAGIC - Visualizar o pipeline como um grafo (DAG)
# MAGIC - Arrastar e conectar fontes, transformações e destinos
# MAGIC - Monitorar execuções e qualidade de dados
# MAGIC - Configurar agendamento
# MAGIC
# MAGIC O pipeline que construímos via SQL (notebooks `03_pipeline/*.sql`) aparece
# MAGIC automaticamente no Designer — a interface visual é apenas outra forma de ver o mesmo pipeline.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Criando o Pipeline no Lakeflow
# MAGIC
# MAGIC ### Passo 1: Acessar Lakeflow
# MAGIC 1. No menu lateral, clique em **"Data Engineering"** → **"Pipelines"**
# MAGIC 2. Clique em **"Create Pipeline"**
# MAGIC
# MAGIC ### Passo 2: Configurar o Pipeline
# MAGIC | Campo | Valor |
# MAGIC |-------|-------|
# MAGIC | **Nome** | `workshop_bbts_pipeline` |
# MAGIC | **Product Edition** | `Advanced` (para usar Expectations) |
# MAGIC | **Pipeline Mode** | `Triggered` (execução manual/agendada) |
# MAGIC | **Catalog** | `workshop_bbts` |
# MAGIC | **Target Schema** | *(deixar vazio — cada tabela especifica seu schema)* |
# MAGIC
# MAGIC ### Passo 3: Adicionar Source Code
# MAGIC Na seção **"Source Code"**, adicione os notebooks na ordem:
# MAGIC 1. `03_pipeline/01_bronze.sql`
# MAGIC 2. `03_pipeline/02_silver.sql`
# MAGIC 3. `03_pipeline/03_dimensoes.sql`
# MAGIC 4. `03_pipeline/04_fatos.sql`
# MAGIC 5. `03_pipeline/05_refined.sql`
# MAGIC
# MAGIC ### Passo 4: Configurar Compute
# MAGIC - Selecione **"Serverless"** (recomendado)
# MAGIC - Ou configure um cluster dedicado se necessário
# MAGIC
# MAGIC ### Passo 5: Salvar e Executar
# MAGIC - Clique em **"Create"**
# MAGIC - Clique em **"Start"** para executar o pipeline pela primeira vez
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Entendendo a Visualização do DAG
# MAGIC
# MAGIC Após a primeira execução, o Designer mostra o grafo completo:
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────────────────────────────────────────────────────────┐
# MAGIC │                        DAG DO PIPELINE                               │
# MAGIC │                                                                      │
# MAGIC │  [fonte_municipios]──►[bronze.municipios]──►[silver.municipios]──┐   │
# MAGIC │  [fonte_agencias]───►[bronze.agencias]────►[silver.agencias]───┐ │   │
# MAGIC │  [fonte_clientes]───►[bronze.clientes]────►[silver.clientes]─┐ │ │   │
# MAGIC │  [fonte_corresp]────►[bronze.correspondentes]──►[silver...]──┤ │ │   │
# MAGIC │  [fonte_operacoes]──►[bronze.operacoes]───►[silver.operacoes]│ │ │   │
# MAGIC │  [fonte_cobrancas]──►[bronze.cobrancas]───►[silver.cobrancas]│ │ │   │
# MAGIC │  [fonte_seguros]────►[bronze.seguros]─────►[silver.seguros]──┤ │ │   │
# MAGIC │                                                               │ │ │   │
# MAGIC │                                                               ▼ ▼ ▼   │
# MAGIC │                                          ┌────────────────────────┐   │
# MAGIC │                                          │     GOLD TRUSTED       │   │
# MAGIC │                                          │  dim_tempo             │   │
# MAGIC │                                          │  dim_municipio         │   │
# MAGIC │                                          │  dim_agencia           │   │
# MAGIC │                                          │  dim_correspondente    │   │
# MAGIC │                                          │  dim_cliente           │   │
# MAGIC │                                          │  fato_operacao_credito │   │
# MAGIC │                                          │  fato_cobranca         │   │
# MAGIC │                                          │  fato_seguro           │   │
# MAGIC │                                          └───────────┬────────────┘   │
# MAGIC │                                                      │                │
# MAGIC │                                                      ▼                │
# MAGIC │                                          ┌────────────────────────┐   │
# MAGIC │                                          │     GOLD REFINED       │   │
# MAGIC │                                          │  mv_credito_mun_mes    │   │
# MAGIC │                                          │  mv_inadimpl_agencia   │   │
# MAGIC │                                          │  mv_cobranca_recup     │   │
# MAGIC │                                          │  mv_perfil_pagador     │   │
# MAGIC │                                          │  mv_corresp_perf       │   │
# MAGIC │                                          └────────────────────────┘   │
# MAGIC │                                                                      │
# MAGIC └─────────────────────────────────────────────────────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC ### Elementos Visuais no Designer
# MAGIC
# MAGIC | Ícone/Cor | Significado |
# MAGIC |-----------|-------------|
# MAGIC | 🟢 Verde | Tabela/view processada com sucesso |
# MAGIC | 🔴 Vermelho | Falha na expectation (FAIL UPDATE) |
# MAGIC | 🟡 Amarelo | Linhas rejeitadas por expectations (DROP ROW) |
# MAGIC | Setas | Dependência entre tabelas |
# MAGIC | Badge numérico | Quantidade de registros processados |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Monitorando Qualidade no Designer
# MAGIC
# MAGIC ### Aba "Data Quality"
# MAGIC Após execução, clique em qualquer tabela silver para ver:
# MAGIC - Quantas linhas passaram cada expectation
# MAGIC - Quantas foram rejeitadas (DROP ROW)
# MAGIC - Histórico de qualidade entre runs
# MAGIC
# MAGIC ### Aba "Run History"
# MAGIC - Tempo de execução de cada run
# MAGIC - Volume processado por tabela
# MAGIC - Eventos e erros
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Agendamento
# MAGIC
# MAGIC Para agendar execuções periódicas:
# MAGIC 1. Na página do pipeline, clique em **"Schedule"**
# MAGIC 2. Configure:
# MAGIC    - **Frequência:** Diário, horário, ou CRON customizado
# MAGIC    - **Exemplo CRON:** `0 6 * * *` (todo dia às 6h)
# MAGIC 3. Salve
# MAGIC
# MAGIC O pipeline será acionado automaticamente no horário configurado.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Criando Visualmente (sem SQL)
# MAGIC
# MAGIC O Designer também permite criar pipelines **sem código**:
# MAGIC
# MAGIC ### Adicionando uma Source
# MAGIC 1. Clique em **"+ Add"** → **"Source"**
# MAGIC 2. Selecione o tipo: Table, File (Auto Loader), ou Kafka
# MAGIC 3. Configure path/tabela de origem
# MAGIC
# MAGIC ### Adicionando Transformação
# MAGIC 1. Clique na tabela fonte → **"+ Add transformation"**
# MAGIC 2. Escolha: Filter, Select columns, Rename, Cast, Expression
# MAGIC 3. Configure visualmente
# MAGIC
# MAGIC ### Adicionando Expectations (visual)
# MAGIC 1. Clique na tabela destino → **"Quality"**
# MAGIC 2. Adicione regras no formato visual
# MAGIC 3. Defina o modo de violação
# MAGIC
# MAGIC ### Publicando
# MAGIC 1. Revise o DAG gerado
# MAGIC 2. Clique em **"Publish"**
# MAGIC 3. O Designer gera o SQL equivalente automaticamente
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Quando Usar Designer vs SQL?
# MAGIC
# MAGIC | Cenário | Recomendação |
# MAGIC |---------|-------------|
# MAGIC | Pipeline complexo com lógica de negócio | SQL em notebooks (versionável, testável) |
# MAGIC | Prototipação rápida | Designer visual |
# MAGIC | Democratizar para analistas | Designer visual |
# MAGIC | CI/CD e DevOps | SQL + Asset Bundles |
# MAGIC | Workshop/treinamento | Ambos (mostrar equivalência) |
# MAGIC
# MAGIC > No contexto deste workshop, construímos via SQL para garantir **reprodutibilidade e versionamento**.
# MAGIC > O Designer mostra visualmente o que o SQL define — são duas interfaces para o mesmo pipeline.
