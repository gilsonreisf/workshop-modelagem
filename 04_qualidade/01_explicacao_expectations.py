# Databricks notebook source
# MAGIC %md
# MAGIC # Qualidade de Dados com Expectations
# MAGIC
# MAGIC ## O que são Expectations?
# MAGIC
# MAGIC Expectations são regras declarativas de qualidade de dados embutidas diretamente nas definições
# MAGIC de tabelas em Spark Declarative Pipelines. Elas definem **o que é aceitável** — o pipeline decide o que fazer
# MAGIC quando a regra é violada.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Modos de Violação
# MAGIC
# MAGIC | Modo | Comportamento | Quando Usar |
# MAGIC |------|--------------|-------------|
# MAGIC | `ON VIOLATION DROP ROW` | Remove silenciosamente linhas inválidas | Dados opcionais, limpeza tolerante |
# MAGIC | `ON VIOLATION FAIL UPDATE` | Falha o pipeline inteiro | Dados críticos que não podem ter erro |
# MAGIC | *(sem cláusula)* | Registra a violação mas mantém a linha | Monitoramento sem ação |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Exemplos Aplicados ao Nosso Modelo
# MAGIC
# MAGIC ### Validações Estruturais (não nulos, chaves)
# MAGIC ```sql
# MAGIC CONSTRAINT cliente_id_not_null EXPECT (cliente_id IS NOT NULL) ON VIOLATION DROP ROW
# MAGIC CONSTRAINT operacao_id_not_null EXPECT (operacao_id IS NOT NULL) ON VIOLATION FAIL UPDATE
# MAGIC ```
# MAGIC
# MAGIC ### Validações de Domínio (ranges, valores permitidos)
# MAGIC ```sql
# MAGIC CONSTRAINT score_range EXPECT (score_credito BETWEEN 0 AND 1000) ON VIOLATION DROP ROW
# MAGIC CONSTRAINT valor_positivo EXPECT (valor_contratado > 0) ON VIOLATION DROP ROW
# MAGIC CONSTRAINT tipo_valido EXPECT (tipo_pessoa IN ('PF', 'PJ')) ON VIOLATION DROP ROW
# MAGIC CONSTRAINT uf_valida EXPECT (length(uf) = 2) ON VIOLATION DROP ROW
# MAGIC ```
# MAGIC
# MAGIC ### Validações de Integridade Referencial
# MAGIC ```sql
# MAGIC CONSTRAINT municipio_ref_not_null EXPECT (municipio_id IS NOT NULL) ON VIOLATION DROP ROW
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Onde Aplicamos no Pipeline
# MAGIC
# MAGIC As expectations estão definidas na **camada Silver** (`03_pipeline/02_silver.sql`), pois é onde fazemos
# MAGIC a validação e limpeza dos dados antes de promovê-los ao modelo dimensional.
# MAGIC
# MAGIC ```
# MAGIC Bronze (dados crus) ──► Silver (validação + limpeza) ──► Gold (modelo confiável)
# MAGIC                              ▲
# MAGIC                              │
# MAGIC                        EXPECTATIONS AQUI
# MAGIC ```
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Monitoramento de Qualidade
# MAGIC
# MAGIC Após executar o pipeline, o Lakeflow exibe automaticamente:
# MAGIC - Quantidade de registros que passaram/falharam por expectation
# MAGIC - Taxa de rejeição por tabela
# MAGIC - Histórico de qualidade entre execuções
# MAGIC
# MAGIC Isso aparece na aba **"Data Quality"** do pipeline no Lakeflow UI.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Demonstração: Consultando Métricas de Qualidade
# MAGIC
# MAGIC Após a execução do pipeline, podemos consultar o event log para ver o resultado das expectations.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Substitua pelo nome do pipeline criado
# MAGIC -- Esta query funciona após pelo menos uma execução do pipeline
# MAGIC
# MAGIC -- SELECT
# MAGIC --   details:flow_definition.output_dataset AS tabela,
# MAGIC --   details:flow_progress.data_quality.expectations AS expectations
# MAGIC -- FROM event_log(TABLE(system.pipeline.<pipeline_id>))
# MAGIC -- WHERE event_type = 'flow_progress'
# MAGIC --   AND details:flow_progress.data_quality IS NOT NULL
# MAGIC -- ORDER BY timestamp DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Boas Práticas de Qualidade
# MAGIC
# MAGIC 1. **Valide na Silver, confie na Gold** — Expectations na silver garantem que apenas dados válidos chegam às dimensões/fatos
# MAGIC 2. **Use `FAIL UPDATE` com parcimônia** — Apenas para dados que nunca podem estar errados (PKs, campos obrigatórios críticos)
# MAGIC 3. **Monitore, não apenas rejeite** — Expectations sem cláusula de violação servem como alertas
# MAGIC 4. **Documente os thresholds** — Se a taxa de rejeição > X%, investigue a fonte
# MAGIC 5. **Combine com COMMENTs** — Descreva o que cada constraint valida para que o time de dados entenda

# COMMAND ----------

# MAGIC %md
# MAGIC ## Extras: Unity Catalog Data Quality Monitors
# MAGIC
# MAGIC Além das expectations no pipeline, o Unity Catalog oferece **Monitors** para profiling contínuo:
# MAGIC
# MAGIC ```sql
# MAGIC -- Criar monitor em uma tabela gold
# MAGIC CREATE MONITOR workshop_bbts.gold_trusted.fato_operacao_credito
# MAGIC WITH (
# MAGIC   SCHEDULE = CRON '0 0 * * *',  -- diário
# MAGIC   SLICING_EXPRS = ['produto_credito', 'status']
# MAGIC );
# MAGIC ```
# MAGIC
# MAGIC Monitors geram:
# MAGIC - Perfil estatístico (nulls, distinct, min/max/avg)
# MAGIC - Detecção de drift (distribuição mudou?)
# MAGIC - Alertas configuráveis
# MAGIC
# MAGIC > **Nota:** Monitors complementam expectations — expectations são **preventivas** (no pipeline),
# MAGIC > monitors são **detectivos** (sobre dados já materializados).
