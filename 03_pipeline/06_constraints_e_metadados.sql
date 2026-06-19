-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Metadados — COMMENTs em Colunas
-- MAGIC
-- MAGIC Este notebook aplica COMMENTs descritivos nas colunas das tabelas do modelo dimensional.
-- MAGIC
-- MAGIC Os COMMENTs são essenciais para:
-- MAGIC - **Genie** entender o contexto e responder perguntas em linguagem natural
-- MAGIC - **Unity Catalog** exibir descrições no catálogo de dados
-- MAGIC - **Power BI** apresentar tooltips descritivos
-- MAGIC - **Documentação viva** que acompanha os dados
-- MAGIC
-- MAGIC > **Nota:** Execute este notebook **após** o pipeline completar com sucesso.
-- MAGIC > Usa a sintaxe `COMMENT ON COLUMN` (compatível com Materialized Views e Streaming Tables).

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## dim_tempo

-- COMMAND ----------

COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_tempo.data_id IS 'Chave da dimensão tempo (formato YYYYMMDD)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_tempo.data_referencia IS 'Data de referência';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_tempo.ano IS 'Ano de referência';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_tempo.mes IS 'Mês (1 a 12)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_tempo.dia IS 'Dia do mês';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_tempo.trimestre IS 'Trimestre (1 a 4)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_tempo.dia_semana IS 'Nome do dia da semana';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_tempo.flag_fim_semana IS 'Indica se é fim de semana (sábado ou domingo)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_tempo.ano_mes IS 'Ano-mês no formato YYYY-MM';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_tempo.ano_trimestre IS 'Ano e trimestre no formato YYYY-QN';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## dim_municipio

-- COMMAND ----------

COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_municipio.municipio_id IS 'Identificador unico do municipio (PK)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_municipio.nome_municipio IS 'Nome oficial do municipio';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_municipio.codigo_ibge IS 'Codigo IBGE do municipio (7 digitos)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_municipio.uf IS 'Unidade federativa (sigla 2 caracteres)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_municipio.regiao IS 'Regiao geografica: Norte, Nordeste, Centro-Oeste, Sudeste, Sul';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_municipio.populacao_estimada IS 'Populacao estimada pelo IBGE';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_municipio.porte_municipio IS 'Classificacao: Pequeno (<20k), Medio (<100k), Grande (<500k), Metropole';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## dim_agencia

-- COMMAND ----------

COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_agencia.agencia_id IS 'Identificador unico da agencia (PK)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_agencia.codigo_agencia IS 'Codigo identificador da agencia';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_agencia.nome_agencia IS 'Nome fantasia da agencia';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_agencia.tipo_agencia IS 'Classificacao: Completa, Posto de Atendimento, Digital, Empresarial';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_agencia.municipio_id IS 'FK para dim_municipio - localizacao da agencia';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_agencia.status IS 'Situacao operacional: Ativa, Temporariamente Fechada, Em Reforma';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## dim_correspondente

-- COMMAND ----------

COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_correspondente.correspondente_id IS 'Identificador unico do correspondente (PK)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_correspondente.razao_social IS 'Razao social da empresa correspondente';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_correspondente.cnpj IS 'CNPJ sem formatacao';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_correspondente.categoria IS 'Tipo: Loterica, Supermercado, Farmacia, Posto, Fintech';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_correspondente.municipio_id IS 'FK para dim_municipio';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_correspondente.limite_transacional_diario IS 'Limite diario autorizado para transacoes (R$)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## dim_cliente (SCD Tipo 2)
-- MAGIC
-- MAGIC A `dim_cliente` é uma Streaming Table SCD Tipo 2 com colunas gerenciadas pelo Databricks:
-- MAGIC - `__start_at`: início da vigência da versão
-- MAGIC - `__end_at`: fim da vigência (NULL = versão corrente)

-- COMMAND ----------

COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_cliente.cliente_id IS 'Natural Key do cliente (repetida entre versoes no SCD Tipo 2)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_cliente.tipo_pessoa IS 'Tipo: PF (Pessoa Fisica) ou PJ (Pessoa Juridica)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_cliente.documento IS 'CPF (PF) ou CNPJ (PJ) sem formatacao';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_cliente.nome IS 'Nome completo (PF) ou razao social (PJ)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_cliente.faixa_renda IS 'Faixa de renda declarada em salarios minimos';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_cliente.score_credito IS 'Score de credito (0 a 1000) - vigente nesta versao';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_cliente.classificacao_pagador IS 'Bom Pagador (score >= 500) ou Mau Pagador - vigente nesta versao';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_cliente.agencia_id IS 'Agencia de relacionamento vigente nesta versao';
COMMENT ON COLUMN workshop_bbts.gold_trusted.dim_cliente.uf_residencia IS 'UF de residencia do cliente';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## fato_operacao_credito

-- COMMAND ----------

COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.operacao_id IS 'Identificador unico da operacao (PK)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.cliente_id IS 'FK para dim_cliente (natural key)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.agencia_id IS 'FK para dim_agencia - agencia que originou';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.correspondente_id IS 'FK para dim_correspondente (NULL se originado na agencia)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.data_contratacao_id IS 'FK para dim_tempo (formato YYYYMMDD)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.produto_credito IS 'Produto: Pessoal, Consignado, Imobiliario, Veicular, Capital de Giro, Antecipacao';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.valor_contratado IS 'Valor total do contrato (R$)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.valor_parcela IS 'Valor da parcela mensal (R$)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.prazo_meses IS 'Prazo total do contrato em meses';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.taxa_juros_mensal IS 'Taxa de juros mensal (pct)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.status IS 'Status: Em dia, Quitado, Inadimplente';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.dias_atraso IS 'Dias em atraso (0 se adimplente)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.flag_inadimplente IS 'Flag: 1 = inadimplente, 0 = adimplente';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_operacao_credito.receita_juros_estimada IS 'Receita estimada de juros ao longo do contrato (R$)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## fato_cobranca

-- COMMAND ----------

COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_cobranca.cobranca_id IS 'Identificador unico da acao de cobranca (PK)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_cobranca.operacao_id IS 'FK para fato_operacao_credito';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_cobranca.cliente_id IS 'FK para dim_cliente (natural key)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_cobranca.data_acao_id IS 'FK para dim_tempo';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_cobranca.valor_divida IS 'Valor em aberto na data da acao (R$)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_cobranca.valor_recuperado IS 'Valor efetivamente recuperado (R$)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_cobranca.fase_cobranca IS 'Fase: Notificacao, Negociacao, Acordo, Protesto, Encerrado';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_cobranca.canal_cobranca IS 'Canal: Telefone, SMS, E-mail, Carta, WhatsApp, Presencial';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_cobranca.resultado IS 'Resultado: Recuperado, Sem contato, Recusado, Em negociacao';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_cobranca.flag_recuperado IS 'Flag: 1 = recuperado, 0 = sem recuperacao';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_cobranca.taxa_recuperacao_pct IS 'Percentual recuperado sobre o valor da divida (pct)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## fato_seguro

-- COMMAND ----------

COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_seguro.seguro_id IS 'Identificador unico da apolice (PK)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_seguro.operacao_id IS 'FK para fato_operacao_credito (NULL se seguro avulso)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_seguro.cliente_id IS 'FK para dim_cliente (natural key)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_seguro.data_inicio_id IS 'FK para dim_tempo';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_seguro.tipo_seguro IS 'Tipo: Prestamista, Residencial, Veicular, Vida, Empresarial';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_seguro.seguradora IS 'Seguradora responsavel pela apolice';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_seguro.premio_mensal IS 'Valor do premio mensal (R$)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_seguro.valor_cobertura IS 'Valor maximo de cobertura (R$)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_seguro.houve_sinistro IS 'Indica se houve acionamento de sinistro';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_seguro.valor_sinistro IS 'Valor pago em sinistro (R$)';
COMMENT ON COLUMN workshop_bbts.gold_trusted.fato_seguro.taxa_sinistralidade_pct IS 'Percentual do sinistro sobre a cobertura (pct)';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Validação — Constraints Criadas (PK/FK)

-- COMMAND ----------

SELECT
  table_schema,
  table_name,
  constraint_name,
  constraint_type
FROM workshop_bbts.information_schema.table_constraints
WHERE table_catalog = 'workshop_bbts'
  AND constraint_type IN ('PRIMARY KEY', 'FOREIGN KEY')
ORDER BY table_schema, table_name, constraint_type;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Validação — COMMENTs Aplicados

-- COMMAND ----------

SELECT
  table_name,
  column_name,
  comment
FROM workshop_bbts.information_schema.columns
WHERE table_catalog = 'workshop_bbts'
  AND table_schema = 'gold_trusted'
  AND comment IS NOT NULL
ORDER BY table_name, ordinal_position;
