-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Pipeline Declarativo — Camada Gold Refined
-- MAGIC
-- MAGIC Materialized Views pré-agregadas para consumo direto pelo Power BI.
-- MAGIC
-- MAGIC Estas views representam o "cubo analítico" — visões otimizadas que eliminam
-- MAGIC a necessidade de JOINs complexos na ferramenta de BI.
-- MAGIC
-- MAGIC > **Nota:** Este notebook faz parte de um Spark Declarative Pipeline (SDP).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## mv_credito_por_municipio_mes
-- MAGIC
-- MAGIC Visão de volume e valor de crédito agregados por município e mês.
-- MAGIC Ideal para mapas e análises geográficas no Power BI.

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_refined.mv_credito_por_municipio_mes
COMMENT 'Cubo: volume e valor de crédito por município e período - para análise geográfica no Power BI'
AS SELECT
  t.ano,
  t.mes,
  t.ano_mes,
  t.trimestre,
  m.municipio_id,
  m.nome_municipio,
  m.uf,
  m.regiao,
  m.porte_municipio,
  f.produto_credito,
  count(*) AS qtd_operacoes,
  sum(f.valor_contratado) AS total_valor_contratado,
  avg(f.valor_contratado) AS ticket_medio,
  sum(f.flag_inadimplente) AS qtd_inadimplentes,
  round(sum(f.flag_inadimplente) * 100.0 / count(*), 2) AS taxa_inadimplencia_pct,
  avg(f.taxa_juros_mensal) AS taxa_juros_media,
  avg(f.prazo_meses) AS prazo_medio_meses
FROM gold_trusted.fato_operacao_credito f
INNER JOIN gold_trusted.dim_tempo t ON f.data_contratacao_id = t.data_id
INNER JOIN gold_trusted.dim_agencia a ON f.agencia_id = a.agencia_id
INNER JOIN gold_trusted.dim_municipio m ON a.municipio_id = m.municipio_id
GROUP BY ALL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## mv_inadimplencia_por_agencia
-- MAGIC
-- MAGIC Visão de inadimplência por agência e período.
-- MAGIC Permite ranking de agências por performance de crédito.

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_refined.mv_inadimplencia_por_agencia
COMMENT 'Cubo: taxa de inadimplência por agência e período - ranking de performance'
AS SELECT
  t.ano,
  t.trimestre,
  t.ano_trimestre,
  a.agencia_id,
  a.codigo_agencia,
  a.nome_agencia,
  a.tipo_agencia,
  a.uf,
  a.regiao,
  count(*) AS total_operacoes,
  sum(f.flag_inadimplente) AS total_inadimplentes,
  round(sum(f.flag_inadimplente) * 100.0 / count(*), 2) AS taxa_inadimplencia_pct,
  sum(f.valor_contratado) AS volume_credito_total,
  sum(CASE WHEN f.flag_inadimplente = 1 THEN f.valor_contratado ELSE 0 END) AS volume_inadimplente,
  avg(f.dias_atraso) AS media_dias_atraso
FROM gold_trusted.fato_operacao_credito f
INNER JOIN gold_trusted.dim_tempo t ON f.data_contratacao_id = t.data_id
INNER JOIN gold_trusted.dim_agencia a ON f.agencia_id = a.agencia_id
GROUP BY ALL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## mv_cobranca_recuperacao
-- MAGIC
-- MAGIC Efetividade da cobrança extrajudicial por canal, fase e período.

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_refined.mv_cobranca_recuperacao
COMMENT 'Cubo: efetividade de recuperação de crédito por canal e período - análise de cobrança'
AS SELECT
  t.ano,
  t.mes,
  t.ano_mes,
  t.trimestre,
  c.fase_cobranca,
  c.canal_cobranca,
  c.resultado,
  count(*) AS qtd_acoes,
  sum(c.valor_divida) AS total_valor_divida,
  sum(c.valor_recuperado) AS total_valor_recuperado,
  round(
    CASE WHEN sum(c.valor_divida) > 0
      THEN sum(c.valor_recuperado) / sum(c.valor_divida) * 100
      ELSE 0
    END, 2
  ) AS taxa_recuperacao_pct,
  sum(c.flag_recuperado) AS qtd_recuperados,
  round(sum(c.flag_recuperado) * 100.0 / count(*), 2) AS pct_sucesso
FROM gold_trusted.fato_cobranca c
INNER JOIN gold_trusted.dim_tempo t ON c.data_acao_id = t.data_id
GROUP BY ALL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## mv_perfil_pagador
-- MAGIC
-- MAGIC Distribuição de bons/maus pagadores por região, faixa de renda e faixa de risco.
-- MAGIC Responde à pergunta: "Quem são os bons e maus pagadores?"

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_refined.mv_perfil_pagador
COMMENT 'Cubo: perfil de pagador por região e faixa de risco - responde quem são bons/maus pagadores'
AS SELECT
  cl.uf_residencia AS uf,
  cl.faixa_renda,
  cl.faixa_risco,
  cl.classificacao_pagador,
  cl.tipo_pessoa,
  count(DISTINCT cl.cliente_id) AS qtd_clientes,
  count(f.operacao_id) AS qtd_operacoes,
  sum(f.valor_contratado) AS total_contratado,
  avg(f.valor_contratado) AS ticket_medio,
  sum(f.flag_inadimplente) AS qtd_inadimplentes,
  round(
    CASE WHEN count(f.operacao_id) > 0
      THEN sum(f.flag_inadimplente) * 100.0 / count(f.operacao_id)
      ELSE 0
    END, 2
  ) AS taxa_inadimplencia_pct,
  avg(cl.score_credito) AS score_medio
FROM gold_trusted.dim_cliente cl
LEFT JOIN gold_trusted.fato_operacao_credito f ON cl.cliente_id = f.cliente_id
WHERE cl.__end_at IS NULL
GROUP BY ALL;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## mv_correspondentes_performance
-- MAGIC
-- MAGIC Performance dos correspondentes bancários — volume transacionado e qualidade do crédito originado.

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_refined.mv_correspondentes_performance
COMMENT 'Cubo: performance de correspondentes bancários - volume e qualidade de originação'
AS SELECT
  t.ano,
  t.trimestre,
  co.correspondente_id,
  co.razao_social,
  co.categoria,
  co.uf,
  co.regiao,
  co.status AS status_correspondente,
  count(*) AS qtd_operacoes_originadas,
  sum(f.valor_contratado) AS volume_originado,
  avg(f.valor_contratado) AS ticket_medio_originado,
  sum(f.flag_inadimplente) AS qtd_inadimplentes,
  round(
    CASE WHEN count(*) > 0
      THEN sum(f.flag_inadimplente) * 100.0 / count(*)
      ELSE 0
    END, 2
  ) AS taxa_inadimplencia_pct
FROM gold_trusted.fato_operacao_credito f
INNER JOIN gold_trusted.dim_tempo t ON f.data_contratacao_id = t.data_id
INNER JOIN gold_trusted.dim_correspondente co ON f.correspondente_id = co.correspondente_id
WHERE f.correspondente_id IS NOT NULL
GROUP BY ALL;
