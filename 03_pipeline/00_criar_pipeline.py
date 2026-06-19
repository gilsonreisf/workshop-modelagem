# Databricks notebook source
# MAGIC %md
# MAGIC # Criando o Pipeline Declarativo via UI
# MAGIC
# MAGIC Este notebook contém instruções passo-a-passo para criar e configurar o pipeline
# MAGIC no Lakeflow que executará os notebooks SQL das camadas bronze → silver → gold.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Passo 1: Acessar o Lakeflow
# MAGIC
# MAGIC 1. No menu lateral esquerdo, clique em **"Data Engineering"**
# MAGIC 2. Clique em **"Pipelines"**
# MAGIC 3. Clique no botão **"Create pipeline"** (canto superior direito)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Passo 2: Configuração Geral
# MAGIC
# MAGIC | Campo | Valor |
# MAGIC |-------|-------|
# MAGIC | **Pipeline name** | `workshop_bbts_pipeline` |
# MAGIC | **Pipeline mode** | `Triggered` |
# MAGIC | **Catalog** | `workshop_bbts` |
# MAGIC | **Target schema** | *(deixar vazio — cada notebook define seu próprio schema alvo)* |
# MAGIC
# MAGIC ### Sobre o Pipeline Mode:
# MAGIC - **Triggered:** Executa sob demanda ou em schedule. Ideal para batch.
# MAGIC - **Continuous:** Executa continuamente, processando dados à medida que chegam. Ideal para streaming real-time.
# MAGIC
# MAGIC Para o workshop, usamos **Triggered** pois os dados são estáticos.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Passo 3: Adicionar Source Code (Notebooks)
# MAGIC
# MAGIC Na seção **"Source code"**, clique em **"Add source code"** e adicione cada notebook SQL na ordem:
# MAGIC
# MAGIC | Ordem | Notebook | Camada |
# MAGIC |-------|----------|--------|
# MAGIC | 1 | `/Workspace/<seu-path>/03_pipeline/01_bronze.sql` | Bronze (ingestão) |
# MAGIC | 2 | `/Workspace/<seu-path>/03_pipeline/02_silver.sql` | Silver (limpeza + qualidade) |
# MAGIC | 3 | `/Workspace/<seu-path>/03_pipeline/03_dimensoes.sql` | Gold Trusted (dimensões) |
# MAGIC | 4 | `/Workspace/<seu-path>/03_pipeline/04_fatos.sql` | Gold Trusted (fatos) |
# MAGIC | 5 | `/Workspace/<seu-path>/03_pipeline/05_refined.sql` | Gold Refined (cubo) |
# MAGIC
# MAGIC > **Importante:** A ordem de adição não importa — o pipeline resolve dependências automaticamente
# MAGIC > pelo grafo de referências entre tabelas. Mas mantenha organizado para legibilidade.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Passo 4: Configurar Compute
# MAGIC
# MAGIC Na seção **"Compute"**:
# MAGIC
# MAGIC - **Opção recomendada:** Selecione **"Serverless"**
# MAGIC   - Sem necessidade de configurar cluster
# MAGIC   - Auto-scaling automático
# MAGIC   - Cobrança por uso (DBUs consumidas)
# MAGIC
# MAGIC - **Opção alternativa (se serverless não disponível):**
# MAGIC   - Cluster mode: **Enhanced Autoscaling**
# MAGIC   - Min workers: 1
# MAGIC   - Max workers: 4
# MAGIC   - Photon: **Enabled** (acelera operações SQL)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Passo 5: Configurações Avançadas (Opcional)
# MAGIC
# MAGIC Clique em **"Advanced"** para ver opções adicionais:
# MAGIC
# MAGIC | Configuração | Valor | Motivo |
# MAGIC |-------------|-------|--------|
# MAGIC | **Channel** | `Current` | Usa a versão estável do runtime |
# MAGIC | **Pipelines edition** | `Advanced` | Necessário para usar Expectations com `ON VIOLATION` |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Passo 6: Criar e Executar
# MAGIC
# MAGIC 1. Clique em **"Create"**
# MAGIC 2. Na tela do pipeline, clique em **"Start"**
# MAGIC 3. Aguarde a execução completa (~5-10 minutos na primeira vez)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Passo 7: Validar Execução
# MAGIC
# MAGIC Após a execução, verifique:
# MAGIC
# MAGIC ### Na aba "Graph" (DAG visual):
# MAGIC - Todas as tabelas devem estar em **verde** (sucesso)
# MAGIC - Clique em cada tabela para ver quantidade de registros processados
# MAGIC
# MAGIC ### Na aba "Data Quality":
# MAGIC - Verifique as expectations da camada silver
# MAGIC - Veja quantos registros passaram/falharam cada validação
# MAGIC
# MAGIC ### Via SQL (neste notebook):

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validação pós-execução
# MAGIC
# MAGIC Após o pipeline executar com sucesso, execute as queries abaixo para validar:

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verificar tabelas criadas em cada schema
# MAGIC SHOW TABLES IN workshop_bbts.bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workshop_bbts.silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workshop_bbts.gold_trusted;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW TABLES IN workshop_bbts.gold_refined;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Contagem de registros nas tabelas fato
# MAGIC SELECT 'fato_operacao_credito' AS tabela, count(*) AS registros FROM workshop_bbts.gold_trusted.fato_operacao_credito
# MAGIC UNION ALL
# MAGIC SELECT 'fato_cobranca', count(*) FROM workshop_bbts.gold_trusted.fato_cobranca
# MAGIC UNION ALL
# MAGIC SELECT 'fato_seguro', count(*) FROM workshop_bbts.gold_trusted.fato_seguro;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verificar constraints (PK/FK) criadas
# MAGIC SELECT
# MAGIC   table_name,
# MAGIC   constraint_name,
# MAGIC   constraint_type
# MAGIC FROM information_schema.table_constraints
# MAGIC WHERE table_catalog = 'workshop_bbts'
# MAGIC   AND table_schema IN ('gold_trusted', 'gold_refined')
# MAGIC ORDER BY table_schema, table_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verificar COMMENTs nas tabelas
# MAGIC SELECT
# MAGIC   table_schema,
# MAGIC   table_name,
# MAGIC   comment
# MAGIC FROM information_schema.tables
# MAGIC WHERE table_catalog = 'workshop_bbts'
# MAGIC   AND comment IS NOT NULL
# MAGIC ORDER BY table_schema, table_name;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Amostra da camada refined (cubo)
# MAGIC SELECT * FROM workshop_bbts.gold_refined.mv_perfil_pagador
# MAGIC ORDER BY qtd_operacoes DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC ## Troubleshooting
# MAGIC
# MAGIC | Problema | Solução |
# MAGIC |----------|---------|
# MAGIC | Pipeline falha na bronze com "table not found" | Verifique que o notebook `02_dados_sinteticos/01_gerar_dados.py` foi executado primeiro |
# MAGIC | Expectations rejeitam muitas linhas | Normal para dados sintéticos — verifique na aba Data Quality |
# MAGIC | "Permission denied" no catálogo | Verifique que você tem permissão `CREATE CATALOG` ou peça ao admin |
# MAGIC | Pipeline demora muito | Verifique se há workers suficientes ou use serverless |
# MAGIC | FK reference error | Certifique-se de que os notebooks de dimensões estão no pipeline (dependência) |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Próximos Passos
# MAGIC
# MAGIC Com o pipeline executado com sucesso:
# MAGIC 1. Explore o DAG visual no Lakeflow (notebook `07_lakeflow/01_instrucoes_lakeflow_designer.py`)
# MAGIC 2. Verifique a qualidade dos dados (notebook `04_qualidade/01_explicacao_expectations.py`)
# MAGIC 3. Crie a sala Genie (notebook `06_genie/01_sala_genie.py`)
