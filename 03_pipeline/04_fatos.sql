-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Pipeline Declarativo — Tabelas Fato (Gold Trusted)
-- MAGIC
-- MAGIC Tabelas fato com:
-- MAGIC - **PRIMARY KEY** em cada fato
-- MAGIC - **FOREIGN KEY** referenciando as dimensões
-- MAGIC - Métricas agregáveis
-- MAGIC
-- MAGIC > As FKs declarativas permitem que o Power BI detecte relações automaticamente
-- MAGIC > e que o otimizador elimine JOINs desnecessários em certas consultas.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## fato_operacao_credito
-- MAGIC
-- MAGIC **Grão:** 1 linha = 1 contrato de crédito.

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_trusted.fato_operacao_credito(
  operacao_id INT NOT NULL,
  cliente_id INT NOT NULL,
  agencia_id INT NOT NULL,
  correspondente_id INT,
  data_contratacao_id INT NOT NULL,
  produto_credito STRING,
  valor_contratado DOUBLE,
  valor_parcela DOUBLE,
  prazo_meses INT,
  taxa_juros_mensal DOUBLE,
  data_contratacao DATE,
  data_vencimento_final DATE,
  status STRING,
  dias_atraso INT,
  flag_inadimplente INT,
  receita_juros_estimada DOUBLE,
  CONSTRAINT pk_fato_op_credito PRIMARY KEY (operacao_id),
  CONSTRAINT fk_op_tempo FOREIGN KEY (data_contratacao_id) REFERENCES gold_trusted.dim_tempo(data_id)
)
COMMENT 'Fato de operações de crédito - cada linha é um contrato. Métricas: valor, prazo, taxa, inadimplência'
AS SELECT
  o.operacao_id,
  o.cliente_id,
  o.agencia_id,
  o.correspondente_id,
  cast(date_format(o.data_contratacao, 'yyyyMMdd') AS INT) AS data_contratacao_id,
  o.produto_credito,
  o.valor_contratado,
  o.valor_parcela,
  o.prazo_meses,
  o.taxa_juros_mensal,
  o.data_contratacao,
  o.data_vencimento_final,
  o.status,
  o.dias_atraso,
  CASE WHEN o.status = 'Inadimplente' THEN 1 ELSE 0 END AS flag_inadimplente,
  o.valor_contratado * o.taxa_juros_mensal / 100 * o.prazo_meses AS receita_juros_estimada
FROM silver.operacoes_credito o;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## fato_cobranca
-- MAGIC
-- MAGIC **Grão:** 1 linha = 1 ação de cobrança extrajudicial.

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_trusted.fato_cobranca(
  cobranca_id INT NOT NULL,
  operacao_id INT NOT NULL,
  cliente_id INT NOT NULL,
  data_acao_id INT NOT NULL,
  valor_divida DOUBLE,
  valor_recuperado DOUBLE,
  fase_cobranca STRING,
  canal_cobranca STRING,
  data_acao DATE,
  resultado STRING,
  flag_recuperado INT,
  taxa_recuperacao_pct DOUBLE,
  CONSTRAINT pk_fato_cobranca PRIMARY KEY (cobranca_id),
  CONSTRAINT fk_cob_tempo FOREIGN KEY (data_acao_id) REFERENCES gold_trusted.dim_tempo(data_id)
)
COMMENT 'Fato de cobrança extrajudicial - cada linha é uma ação de recuperação de crédito'
AS SELECT
  c.cobranca_id,
  c.operacao_id,
  c.cliente_id,
  cast(date_format(c.data_acao, 'yyyyMMdd') AS INT) AS data_acao_id,
  c.valor_divida,
  c.valor_recuperado,
  c.fase_cobranca,
  c.canal_cobranca,
  c.data_acao,
  c.resultado,
  CASE WHEN c.valor_recuperado > 0 THEN 1 ELSE 0 END AS flag_recuperado,
  CASE
    WHEN c.valor_divida > 0 THEN round(c.valor_recuperado / c.valor_divida * 100, 2)
    ELSE 0
  END AS taxa_recuperacao_pct
FROM silver.cobrancas c;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## fato_seguro
-- MAGIC
-- MAGIC **Grão:** 1 linha = 1 apólice de seguro.

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_trusted.fato_seguro(
  seguro_id INT NOT NULL,
  operacao_id INT,
  cliente_id INT NOT NULL,
  data_inicio_id INT NOT NULL,
  tipo_seguro STRING,
  seguradora STRING,
  premio_mensal DOUBLE,
  valor_cobertura DOUBLE,
  data_inicio_vigencia DATE,
  data_fim_vigencia DATE,
  status_apolice STRING,
  houve_sinistro BOOLEAN,
  valor_sinistro DOUBLE,
  taxa_sinistralidade_pct DOUBLE,
  CONSTRAINT pk_fato_seguro PRIMARY KEY (seguro_id),
  CONSTRAINT fk_seg_tempo FOREIGN KEY (data_inicio_id) REFERENCES gold_trusted.dim_tempo(data_id)
)
COMMENT 'Fato de seguros - cada linha é uma apólice. Métricas: prêmio, cobertura, sinistralidade'
AS SELECT
  s.seguro_id,
  s.operacao_id,
  s.cliente_id,
  cast(date_format(s.data_inicio_vigencia, 'yyyyMMdd') AS INT) AS data_inicio_id,
  s.tipo_seguro,
  s.seguradora,
  s.premio_mensal,
  s.valor_cobertura,
  s.data_inicio_vigencia,
  s.data_fim_vigencia,
  s.status_apolice,
  s.houve_sinistro,
  s.valor_sinistro,
  CASE
    WHEN s.valor_cobertura > 0 THEN round(s.valor_sinistro / s.valor_cobertura * 100, 2)
    ELSE 0
  END AS taxa_sinistralidade_pct
FROM silver.seguros s;
