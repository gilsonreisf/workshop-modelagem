-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Pipeline Declarativo — Camada Silver
-- MAGIC
-- MAGIC Limpeza, padronização e enriquecimento dos dados.
-- MAGIC Aqui aplicamos:
-- MAGIC - Tratamento de nulos
-- MAGIC - Padronização de strings (upper/trim)
-- MAGIC - Validações de qualidade (Expectations)
-- MAGIC - Deduplicação
-- MAGIC
-- MAGIC > **Nota:** Este notebook faz parte de um Spark Declarative Pipeline (SDP).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Municípios (Silver)

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW silver.municipios(
  CONSTRAINT municipio_id_not_null EXPECT (municipio_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT nome_not_null EXPECT (nome_municipio IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT uf_valida EXPECT (length(uf) = 2) ON VIOLATION DROP ROW,
  CONSTRAINT populacao_positiva EXPECT (populacao_estimada > 0) ON VIOLATION FAIL UPDATE
)
COMMENT 'Municípios brasileiros - dados limpos e validados'
AS SELECT
  municipio_id,
  initcap(trim(nome_municipio)) AS nome_municipio,
  codigo_ibge,
  upper(trim(uf)) AS uf,
  initcap(trim(regiao)) AS regiao,
  populacao_estimada,
  latitude,
  longitude
FROM bronze.municipios;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Agências (Silver)

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW silver.agencias(
  CONSTRAINT agencia_id_not_null EXPECT (agencia_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT codigo_not_null EXPECT (codigo_agencia IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT municipio_ref_not_null EXPECT (municipio_id IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Agências bancárias - dados limpos com referência municipal validada'
AS SELECT
  agencia_id,
  upper(trim(codigo_agencia)) AS codigo_agencia,
  initcap(trim(nome_agencia)) AS nome_agencia,
  tipo_agencia,
  municipio_id,
  CASE
    WHEN upper(trim(status)) IN ('ATIVA', 'TEMPORARIAMENTE FECHADA', 'EM REFORMA') THEN initcap(trim(status))
    ELSE 'Desconhecido'
  END AS status,
  data_abertura,
  initcap(trim(gerente_responsavel)) AS gerente_responsavel
FROM bronze.agencias;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Correspondentes (Silver)

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW silver.correspondentes(
  CONSTRAINT correspondente_id_not_null EXPECT (correspondente_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT cnpj_not_null EXPECT (cnpj IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT limite_positivo EXPECT (limite_transacional_diario > 0) ON VIOLATION DROP ROW
)
COMMENT 'Correspondentes bancários - empresas autorizadas validadas'
AS SELECT
  correspondente_id,
  initcap(trim(razao_social)) AS razao_social,
  regexp_replace(cnpj, '[^0-9]', '') AS cnpj,
  categoria,
  municipio_id,
  initcap(trim(status)) AS status,
  data_credenciamento,
  limite_transacional_diario
FROM bronze.correspondentes;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Clientes (Silver)

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW silver.clientes(
  CONSTRAINT cliente_id_not_null EXPECT (cliente_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT documento_not_null EXPECT (documento IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT score_range EXPECT (score_credito BETWEEN 0 AND 1000) ON VIOLATION DROP ROW,
  CONSTRAINT tipo_valido EXPECT (tipo_pessoa IN ('PF', 'PJ')) ON VIOLATION DROP ROW
)
COMMENT 'Clientes PF/PJ - dados limpos com score e classificação de pagador'
AS SELECT
  cliente_id,
  upper(trim(tipo_pessoa)) AS tipo_pessoa,
  regexp_replace(documento, '[^0-9]', '') AS documento,
  initcap(trim(nome)) AS nome,
  data_nascimento,
  faixa_renda,
  score_credito,
  classificacao_pagador,
  agencia_id,
  data_cadastro,
  upper(trim(uf_residencia)) AS uf_residencia
FROM bronze.clientes;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Clientes Histórico (Silver) — Alimenta SCD Tipo 2

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE silver.clientes_historico(
  CONSTRAINT cliente_id_not_null EXPECT (cliente_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT score_range EXPECT (score_credito BETWEEN 0 AND 1000) ON VIOLATION DROP ROW,
  CONSTRAINT data_atualizacao_not_null EXPECT (data_atualizacao IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Histórico de mudanças de clientes - limpo e validado para alimentar SCD Tipo 2'
AS SELECT
  cliente_id,
  upper(trim(tipo_pessoa)) AS tipo_pessoa,
  regexp_replace(documento, '[^0-9]', '') AS documento,
  initcap(trim(nome)) AS nome,
  data_nascimento,
  faixa_renda,
  score_credito,
  classificacao_pagador,
  agencia_id,
  data_cadastro,
  upper(trim(uf_residencia)) AS uf_residencia,
  CASE
    WHEN score_credito >= 800 THEN 'A - Excelente'
    WHEN score_credito >= 600 THEN 'B - Bom'
    WHEN score_credito >= 400 THEN 'C - Regular'
    WHEN score_credito >= 200 THEN 'D - Ruim'
    ELSE 'E - Muito Ruim'
  END AS faixa_risco,
  data_atualizacao
FROM STREAM(bronze.clientes_historico);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Operações de Crédito (Silver)

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW silver.operacoes_credito(
  CONSTRAINT operacao_id_not_null EXPECT (operacao_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT cliente_ref_not_null EXPECT (cliente_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valor_positivo EXPECT (valor_contratado > 0) ON VIOLATION DROP ROW,
  CONSTRAINT prazo_positivo EXPECT (prazo_meses > 0) ON VIOLATION DROP ROW,
  CONSTRAINT taxa_positiva EXPECT (taxa_juros_mensal > 0) ON VIOLATION DROP ROW,
  CONSTRAINT dias_atraso_valido EXPECT (dias_atraso >= 0) ON VIOLATION DROP ROW
)
COMMENT 'Operações de crédito - contratos validados e padronizados'
AS SELECT
  operacao_id,
  cliente_id,
  agencia_id,
  correspondente_id,
  produto_credito,
  valor_contratado,
  valor_parcela,
  prazo_meses,
  taxa_juros_mensal,
  data_contratacao,
  data_vencimento_final,
  CASE
    WHEN upper(trim(status)) = 'INADIMPLENTE' THEN 'Inadimplente'
    WHEN upper(trim(status)) = 'EM DIA' THEN 'Em dia'
    WHEN upper(trim(status)) = 'QUITADO' THEN 'Quitado'
    ELSE 'Desconhecido'
  END AS status,
  dias_atraso
FROM bronze.operacoes_credito;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Cobranças Extrajudiciais (Silver)

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW silver.cobrancas(
  CONSTRAINT cobranca_id_not_null EXPECT (cobranca_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valor_divida_positivo EXPECT (valor_divida > 0) ON VIOLATION DROP ROW,
  CONSTRAINT valor_recuperado_valido EXPECT (valor_recuperado >= 0) ON VIOLATION DROP ROW
)
COMMENT 'Ações de cobrança extrajudicial - dados validados'
AS SELECT
  cobranca_id,
  operacao_id,
  cliente_id,
  valor_divida,
  valor_recuperado,
  fase_cobranca,
  canal_cobranca,
  data_acao,
  resultado
FROM bronze.cobrancas;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Seguros (Silver)

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW silver.seguros(
  CONSTRAINT seguro_id_not_null EXPECT (seguro_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT premio_positivo EXPECT (premio_mensal > 0) ON VIOLATION DROP ROW,
  CONSTRAINT cobertura_positiva EXPECT (valor_cobertura > 0) ON VIOLATION DROP ROW
)
COMMENT 'Apólices de seguro - dados validados e padronizados'
AS SELECT
  seguro_id,
  operacao_id,
  cliente_id,
  tipo_seguro,
  initcap(trim(seguradora)) AS seguradora,
  premio_mensal,
  valor_cobertura,
  data_inicio_vigencia,
  data_fim_vigencia,
  initcap(trim(status_apolice)) AS status_apolice,
  houve_sinistro,
  valor_sinistro
FROM bronze.seguros;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Transações Financeiras (Silver)

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW silver.transacoes_financeiras(
  CONSTRAINT transacao_id_not_null EXPECT (transacao_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valor_positivo EXPECT (valor > 0) ON VIOLATION DROP ROW,
  CONSTRAINT cliente_ref_not_null EXPECT (cliente_id IS NOT NULL) ON VIOLATION DROP ROW
)
COMMENT 'Transações financeiras - movimentações validadas'
AS SELECT
  transacao_id,
  cliente_id,
  agencia_id,
  correspondente_id,
  tipo_transacao,
  valor,
  data_transacao,
  hora_transacao,
  canal
FROM bronze.transacoes_financeiras;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Auditoria (Silver)

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW silver.auditoria(
  CONSTRAINT auditoria_id_not_null EXPECT (auditoria_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT severidade_valida EXPECT (severidade IN ('Baixa', 'Média', 'Alta', 'Crítica')) ON VIOLATION DROP ROW
)
COMMENT 'Eventos de auditoria e compliance - registros validados'
AS SELECT
  auditoria_id,
  tipo_evento,
  severidade,
  cliente_id,
  agencia_id,
  correspondente_id,
  descricao,
  data_evento,
  hora_evento,
  status,
  initcap(trim(responsavel_analise)) AS responsavel_analise
FROM bronze.auditoria;
