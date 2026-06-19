-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Pipeline Declarativo — Camada Bronze
-- MAGIC
-- MAGIC Ingestão dos dados fonte via Streaming Tables.
-- MAGIC Nesta camada, os dados entram "como estão", sem restrições rígidas.
-- MAGIC
-- MAGIC **Filosofia da Bronze:**
-- MAGIC - Aceitar todos os dados da fonte (sem rejeitar registros)
-- MAGIC - Registrar avisos (warnings) para dados potencialmente problemáticos
-- MAGIC - Não fazer enforce de NOT NULL — isso será feito na Silver
-- MAGIC - Adicionar metadados de ingestão (`_data_ingestao`)
-- MAGIC
-- MAGIC > Os warnings (expectations sem ON VIOLATION) servem como **monitoramento**:
-- MAGIC > aparecem no painel de qualidade do pipeline sem bloquear a ingestão.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Municípios

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze.municipios(
  CONSTRAINT warn_municipio_id_null EXPECT (municipio_id IS NOT NULL),
  CONSTRAINT warn_nome_null EXPECT (nome_municipio IS NOT NULL)
)
COMMENT 'Ingestão bruta de municípios - dados cadastrais de localidades brasileiras'
AS SELECT
  *,
  current_timestamp() AS _data_ingestao
FROM STREAM(fonte.municipios);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Agências

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze.agencias(
  CONSTRAINT warn_agencia_id_null EXPECT (agencia_id IS NOT NULL),
  CONSTRAINT warn_municipio_id_null EXPECT (municipio_id IS NOT NULL)
)
COMMENT 'Ingestão bruta de agências bancárias'
AS SELECT
  *,
  current_timestamp() AS _data_ingestao
FROM STREAM(fonte.agencias);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Correspondentes Bancários

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze.correspondentes(
  CONSTRAINT warn_correspondente_id_null EXPECT (correspondente_id IS NOT NULL),
  CONSTRAINT warn_cnpj_null EXPECT (cnpj IS NOT NULL)
)
COMMENT 'Ingestão bruta de correspondentes bancários autorizados'
AS SELECT
  *,
  current_timestamp() AS _data_ingestao
FROM STREAM(fonte.correspondentes);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Clientes

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze.clientes(
  CONSTRAINT warn_cliente_id_null EXPECT (cliente_id IS NOT NULL),
  CONSTRAINT warn_documento_null EXPECT (documento IS NOT NULL),
  CONSTRAINT warn_agencia_id_null EXPECT (agencia_id IS NOT NULL)
)
COMMENT 'Ingestão bruta de clientes - PF e PJ'
AS SELECT
  *,
  current_timestamp() AS _data_ingestao
FROM STREAM(fonte.clientes);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Clientes — Histórico (para SCD Tipo 2)

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze.clientes_historico(
  CONSTRAINT warn_cliente_id_null EXPECT (cliente_id IS NOT NULL),
  CONSTRAINT warn_data_atualizacao_null EXPECT (data_atualizacao IS NOT NULL)
)
COMMENT 'Ingestão bruta do histórico de mudanças de clientes - alimenta dim_cliente SCD Tipo 2'
AS SELECT
  *,
  current_timestamp() AS _data_ingestao
FROM STREAM(fonte.clientes_historico);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Operações de Crédito

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze.operacoes_credito(
  CONSTRAINT warn_operacao_id_null EXPECT (operacao_id IS NOT NULL),
  CONSTRAINT warn_cliente_id_null EXPECT (cliente_id IS NOT NULL),
  CONSTRAINT warn_agencia_id_null EXPECT (agencia_id IS NOT NULL),
  CONSTRAINT warn_data_contratacao_null EXPECT (data_contratacao IS NOT NULL)
)
COMMENT 'Ingestão bruta de operações de crédito contratadas'
AS SELECT
  *,
  current_timestamp() AS _data_ingestao
FROM STREAM(fonte.operacoes_credito);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Cobranças Extrajudiciais

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze.cobrancas(
  CONSTRAINT warn_cobranca_id_null EXPECT (cobranca_id IS NOT NULL),
  CONSTRAINT warn_operacao_id_null EXPECT (operacao_id IS NOT NULL),
  CONSTRAINT warn_valor_divida_positivo EXPECT (valor_divida > 0)
)
COMMENT 'Ingestão bruta de ações de cobrança extrajudicial'
AS SELECT
  *,
  current_timestamp() AS _data_ingestao
FROM STREAM(fonte.cobrancas);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Seguros

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze.seguros(
  CONSTRAINT warn_seguro_id_null EXPECT (seguro_id IS NOT NULL),
  CONSTRAINT warn_cliente_id_null EXPECT (cliente_id IS NOT NULL),
  CONSTRAINT warn_premio_positivo EXPECT (premio_mensal > 0)
)
COMMENT 'Ingestão bruta de apólices de seguro'
AS SELECT
  *,
  current_timestamp() AS _data_ingestao
FROM STREAM(fonte.seguros);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Transações Financeiras

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze.transacoes_financeiras(
  CONSTRAINT warn_transacao_id_null EXPECT (transacao_id IS NOT NULL),
  CONSTRAINT warn_cliente_id_null EXPECT (cliente_id IS NOT NULL),
  CONSTRAINT warn_valor_positivo EXPECT (valor > 0)
)
COMMENT 'Ingestão bruta de transações financeiras (depósitos, saques, transferências)'
AS SELECT
  *,
  current_timestamp() AS _data_ingestao
FROM STREAM(fonte.transacoes_financeiras);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Auditoria

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE bronze.auditoria(
  CONSTRAINT warn_auditoria_id_null EXPECT (auditoria_id IS NOT NULL),
  CONSTRAINT warn_severidade_valida EXPECT (severidade IN ('Baixa', 'Média', 'Alta', 'Crítica'))
)
COMMENT 'Ingestão bruta de eventos de auditoria e compliance'
AS SELECT
  *,
  current_timestamp() AS _data_ingestao
FROM STREAM(fonte.auditoria);
