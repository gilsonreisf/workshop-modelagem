-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Pipeline Declarativo — Dimensões (Gold Trusted)
-- MAGIC
-- MAGIC Construção do Star Schema com:
-- MAGIC - **PRIMARY KEY** em todas as dimensões
-- MAGIC - **FOREIGN KEY** entre dimensões relacionadas
-- MAGIC - **SCD Tipo 2** na dimensão de clientes (historização de mudanças)
-- MAGIC
-- MAGIC > **Nota:** Para declarar PK em Materialized Views, as colunas-chave devem ser NOT NULL.
-- MAGIC > Isso é feito listando o schema completo da MV com `NOT NULL` nas colunas PK/FK.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## dim_tempo

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_trusted.dim_tempo(
  data_id INT NOT NULL,
  data_referencia DATE,
  ano INT,
  mes INT,
  dia INT,
  trimestre INT,
  dia_semana STRING,
  dia_semana_num INT,
  semana_ano INT,
  flag_fim_semana BOOLEAN,
  ano_mes STRING,
  ano_trimestre STRING,
  CONSTRAINT pk_dim_tempo PRIMARY KEY (data_id)
)
COMMENT 'Dimensão temporal - calendário completo para análise por período'
AS
WITH datas AS (
  SELECT explode(sequence(
    to_date('2020-01-01'),
    to_date('2025-12-31'),
    interval 1 day
  )) AS data_referencia
)
SELECT
  cast(date_format(data_referencia, 'yyyyMMdd') AS INT) AS data_id,
  data_referencia,
  year(data_referencia) AS ano,
  month(data_referencia) AS mes,
  day(data_referencia) AS dia,
  quarter(data_referencia) AS trimestre,
  date_format(data_referencia, 'EEEE') AS dia_semana,
  dayofweek(data_referencia) AS dia_semana_num,
  weekofyear(data_referencia) AS semana_ano,
  CASE
    WHEN dayofweek(data_referencia) IN (1, 7) THEN true
    ELSE false
  END AS flag_fim_semana,
  date_format(data_referencia, 'yyyy-MM') AS ano_mes,
  concat(year(data_referencia), '-Q', quarter(data_referencia)) AS ano_trimestre
FROM datas;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## dim_municipio

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_trusted.dim_municipio(
  municipio_id INT NOT NULL,
  nome_municipio STRING,
  codigo_ibge STRING,
  uf STRING,
  regiao STRING,
  populacao_estimada INT,
  latitude DOUBLE,
  longitude DOUBLE,
  porte_municipio STRING,
  CONSTRAINT pk_dim_municipio PRIMARY KEY (municipio_id)
)
COMMENT 'Dimensão geográfica - municípios brasileiros com dados demográficos'
AS SELECT
  municipio_id,
  nome_municipio,
  codigo_ibge,
  uf,
  regiao,
  populacao_estimada,
  latitude,
  longitude,
  CASE
    WHEN populacao_estimada < 20000 THEN 'Pequeno'
    WHEN populacao_estimada < 100000 THEN 'Médio'
    WHEN populacao_estimada < 500000 THEN 'Grande'
    ELSE 'Metrópole'
  END AS porte_municipio
FROM silver.municipios;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## dim_agencia

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_trusted.dim_agencia(
  agencia_id INT NOT NULL,
  codigo_agencia STRING,
  nome_agencia STRING,
  tipo_agencia STRING,
  municipio_id INT NOT NULL,
  status STRING,
  data_abertura DATE,
  gerente_responsavel STRING,
  uf STRING,
  regiao STRING,
  CONSTRAINT pk_dim_agencia PRIMARY KEY (agencia_id),
  CONSTRAINT fk_agencia_municipio FOREIGN KEY (municipio_id) REFERENCES gold_trusted.dim_municipio(municipio_id)
)
COMMENT 'Dimensão de agências bancárias - pontos de atendimento presencial'
AS SELECT
  a.agencia_id,
  a.codigo_agencia,
  a.nome_agencia,
  a.tipo_agencia,
  a.municipio_id,
  a.status,
  a.data_abertura,
  a.gerente_responsavel,
  m.uf,
  m.regiao
FROM silver.agencias a
INNER JOIN silver.municipios m ON a.municipio_id = m.municipio_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## dim_correspondente

-- COMMAND ----------

CREATE OR REFRESH MATERIALIZED VIEW gold_trusted.dim_correspondente(
  correspondente_id INT NOT NULL,
  razao_social STRING,
  cnpj STRING,
  categoria STRING,
  municipio_id INT NOT NULL,
  status STRING,
  data_credenciamento DATE,
  limite_transacional_diario DOUBLE,
  uf STRING,
  regiao STRING,
  dias_credenciado INT,
  CONSTRAINT pk_dim_correspondente PRIMARY KEY (correspondente_id),
  CONSTRAINT fk_correspondente_municipio FOREIGN KEY (municipio_id) REFERENCES gold_trusted.dim_municipio(municipio_id)
)
COMMENT 'Dimensão de correspondentes bancários - empresas autorizadas a transacionar pelo banco'
AS SELECT
  c.correspondente_id,
  c.razao_social,
  c.cnpj,
  c.categoria,
  c.municipio_id,
  c.status,
  c.data_credenciamento,
  c.limite_transacional_diario,
  m.uf,
  m.regiao,
  datediff(current_date(), c.data_credenciamento) AS dias_credenciado
FROM silver.correspondentes c
INNER JOIN silver.municipios m ON c.municipio_id = m.municipio_id;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## dim_cliente — SCD Tipo 2 (Slowly Changing Dimension)
-- MAGIC
-- MAGIC ### O que é SCD Tipo 2?
-- MAGIC
-- MAGIC Quando um atributo de uma dimensão muda ao longo do tempo (ex: score de crédito de um cliente),
-- MAGIC o SCD Tipo 2 **preserva o histórico** criando uma nova versão do registro.
-- MAGIC
-- MAGIC Cada versão tem:
-- MAGIC - **Natural Key:** identificador real do negócio (`cliente_id`)
-- MAGIC - **Validade:** colunas `__start_at` e `__end_at` indicando quando a versão era vigente
-- MAGIC
-- MAGIC ### Por que usar SCD Tipo 2?
-- MAGIC
-- MAGIC Imagine um cliente que em janeiro tinha score 700 (Bom Pagador) e em março caiu para 400
-- MAGIC (Mau Pagador). Se usarmos SCD Tipo 1 (sobrescrever), perdemos a informação de que as
-- MAGIC operações de crédito de janeiro foram concedidas quando o cliente era bom pagador.
-- MAGIC
-- MAGIC Com SCD Tipo 2, podemos fazer análise temporal precisa:
-- MAGIC - "Na época da contratação, esse cliente era bom ou mau pagador?"
-- MAGIC - "Quantos clientes migraram de Bom para Mau Pagador no último ano?"
-- MAGIC
-- MAGIC ### Implementação no Databricks (Declarative Pipelines)
-- MAGIC
-- MAGIC O Databricks gerencia automaticamente as colunas `__start_at` e `__end_at`
-- MAGIC quando usamos `APPLY CHANGES INTO` com `STORED AS SCD TYPE 2`.
-- MAGIC
-- MAGIC A coluna `SEQUENCE BY` determina a ordem temporal das mudanças.

-- COMMAND ----------

CREATE OR REFRESH STREAMING TABLE gold_trusted.dim_cliente
COMMENT 'Dimensão de clientes SCD Tipo 2 - preserva histórico de mudanças no perfil (score, faixa renda, agência). Cada versão tem validade temporal (__start_at, __end_at). Use __end_at IS NULL para a versão corrente.';

-- COMMAND ----------

APPLY CHANGES INTO gold_trusted.dim_cliente
FROM STREAM(silver.clientes_historico)
KEYS (cliente_id)
SEQUENCE BY data_atualizacao
STORED AS SCD TYPE 2;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Resultado do SCD Tipo 2
-- MAGIC
-- MAGIC A tabela `dim_cliente` terá múltiplas versões por cliente:
-- MAGIC
-- MAGIC | cliente_id | score_credito | classificacao_pagador | faixa_risco | __start_at | __end_at |
-- MAGIC |-----------|--------------|----------------------|-------------|-----------|---------|
-- MAGIC | 1001 | 720 | Bom Pagador | B - Bom | 2022-01-15 | 2023-03-10 |
-- MAGIC | 1001 | 380 | Mau Pagador | D - Ruim | 2023-03-10 | 2024-01-05 |
-- MAGIC | 1001 | 550 | Bom Pagador | C - Regular | 2024-01-05 | NULL |
-- MAGIC
-- MAGIC ### Como consultar:
-- MAGIC
-- MAGIC ```sql
-- MAGIC -- Versão corrente de cada cliente
-- MAGIC SELECT * FROM gold_trusted.dim_cliente WHERE __end_at IS NULL;
-- MAGIC
-- MAGIC -- Perfil do cliente na data de uma operação de crédito
-- MAGIC SELECT f.*, c.classificacao_pagador, c.faixa_risco
-- MAGIC FROM gold_trusted.fato_operacao_credito f
-- MAGIC JOIN gold_trusted.dim_cliente c
-- MAGIC   ON f.cliente_id = c.cliente_id
-- MAGIC   AND f.data_contratacao >= c.__start_at
-- MAGIC   AND f.data_contratacao < coalesce(c.__end_at, '9999-12-31');
-- MAGIC ```
