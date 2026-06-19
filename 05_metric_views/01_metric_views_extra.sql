-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Metric Views — Governança de Métricas (Extra)
-- MAGIC
-- MAGIC ## O que são Metric Views?
-- MAGIC
-- MAGIC Metric Views são definições **governadas** de métricas de negócio no Unity Catalog.
-- MAGIC Elas garantem que todos na organização usem a mesma fórmula para calcular uma métrica.
-- MAGIC
-- MAGIC ### Benefícios
-- MAGIC - **Uma única fonte de verdade** para definições de KPIs
-- MAGIC - **Reutilizáveis** em Genie, AI/BI Dashboards e SQL
-- MAGIC - **Versionadas** pelo Unity Catalog
-- MAGIC - **Governadas** com permissões de acesso
-- MAGIC
-- MAGIC ### Limitações
-- MAGIC > ⚠️ **Metric Views NÃO são suportadas pelo Power BI no momento.**
-- MAGIC > Para consumo via Power BI, utilize Materialized Views (camada refined).
-- MAGIC > Metric Views são úteis para Genie, dashboards nativos e governança de definições.
-- MAGIC
-- MAGIC > ⚠️ **Feature em Public Preview** — pode não estar habilitada em todos os workspaces.
-- MAGIC > Se os comandos abaixo retornarem erro de sintaxe, a feature precisa ser habilitada
-- MAGIC > pelo admin do workspace.
-- MAGIC
-- MAGIC ---
-- MAGIC
-- MAGIC ## Exemplo 1: Taxa de Inadimplência
-- MAGIC
-- MAGIC ```sql
-- MAGIC CREATE OR REPLACE METRIC VIEW gold_trusted.metrica_taxa_inadimplencia
-- MAGIC COMMENT 'Taxa de inadimplência: percentual de operações inadimplentes sobre o total'
-- MAGIC AS SELECT
-- MAGIC   round(
-- MAGIC     sum(CASE WHEN status = 'Inadimplente' THEN 1 ELSE 0 END) * 100.0 / count(*),
-- MAGIC     2
-- MAGIC   ) AS taxa_inadimplencia_pct
-- MAGIC FROM gold_trusted.fato_operacao_credito;
-- MAGIC ```
-- MAGIC
-- MAGIC ## Exemplo 2: Ticket Médio de Crédito
-- MAGIC
-- MAGIC ```sql
-- MAGIC CREATE OR REPLACE METRIC VIEW gold_trusted.metrica_ticket_medio_credito
-- MAGIC COMMENT 'Ticket médio de crédito: valor médio contratado por operação (R$)'
-- MAGIC AS SELECT
-- MAGIC   round(avg(valor_contratado), 2) AS ticket_medio_credito
-- MAGIC FROM gold_trusted.fato_operacao_credito;
-- MAGIC ```
-- MAGIC
-- MAGIC ## Exemplo 3: Taxa de Recuperação de Cobrança
-- MAGIC
-- MAGIC ```sql
-- MAGIC CREATE OR REPLACE METRIC VIEW gold_trusted.metrica_taxa_recuperacao
-- MAGIC COMMENT 'Taxa de recuperação: percentual do valor recuperado sobre o valor em dívida'
-- MAGIC AS SELECT
-- MAGIC   round(
-- MAGIC     CASE WHEN sum(valor_divida) > 0
-- MAGIC       THEN sum(valor_recuperado) / sum(valor_divida) * 100
-- MAGIC       ELSE 0
-- MAGIC     END,
-- MAGIC     2
-- MAGIC   ) AS taxa_recuperacao_pct
-- MAGIC FROM gold_trusted.fato_cobranca;
-- MAGIC ```

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Demonstração: Consulta Equivalente (sem Metric View)
-- MAGIC
-- MAGIC Enquanto Metric Views não estão disponíveis, podemos simular a mesma governança
-- MAGIC usando views regulares com documentação e COMMENTs:

-- COMMAND ----------

CREATE OR REPLACE VIEW workshop_bbts.gold_trusted.v_metrica_taxa_inadimplencia
COMMENT 'Metrica governada: taxa de inadimplencia - percentual de operacoes inadimplentes sobre o total'
AS SELECT
  round(
    sum(CASE WHEN status = 'Inadimplente' THEN 1 ELSE 0 END) * 100.0 / count(*),
    2
  ) AS taxa_inadimplencia_pct
FROM workshop_bbts.gold_trusted.fato_operacao_credito;

-- COMMAND ----------

CREATE OR REPLACE VIEW workshop_bbts.gold_trusted.v_metrica_ticket_medio_credito
COMMENT 'Metrica governada: ticket medio de credito - valor medio contratado por operacao (R$)'
AS SELECT
  round(avg(valor_contratado), 2) AS ticket_medio_credito
FROM workshop_bbts.gold_trusted.fato_operacao_credito;

-- COMMAND ----------

CREATE OR REPLACE VIEW workshop_bbts.gold_trusted.v_metrica_taxa_recuperacao
COMMENT 'Metrica governada: taxa de recuperacao - percentual do valor recuperado sobre o valor em divida'
AS SELECT
  round(
    CASE WHEN sum(valor_divida) > 0
      THEN sum(valor_recuperado) / sum(valor_divida) * 100
      ELSE 0
    END,
    2
  ) AS taxa_recuperacao_pct
FROM workshop_bbts.gold_trusted.fato_cobranca;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Consultando as Métricas

-- COMMAND ----------

SELECT * FROM workshop_bbts.gold_trusted.v_metrica_taxa_inadimplencia;

-- COMMAND ----------

SELECT * FROM workshop_bbts.gold_trusted.v_metrica_ticket_medio_credito;

-- COMMAND ----------

SELECT * FROM workshop_bbts.gold_trusted.v_metrica_taxa_recuperacao;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Metric Views vs Views Regulares vs Materialized Views
-- MAGIC
-- MAGIC | Aspecto | Metric View | View Regular | Materialized View |
-- MAGIC |---------|-------------|--------------|-------------------|
-- MAGIC | **Propósito** | Definir fórmula governada de uma métrica | Encapsular lógica SQL | Pré-computar resultados |
-- MAGIC | **Dados armazenados** | Não (é uma definição semântica) | Não (executa sob demanda) | Sim (dados materializados) |
-- MAGIC | **Power BI** | ❌ Não suportado | ✅ Suportado | ✅ Suportado |
-- MAGIC | **Genie** | ✅ Suportado (entende semântica) | ✅ Suportado | ✅ Suportado |
-- MAGIC | **AI/BI Dashboards** | ✅ Suportado | ✅ Suportado | ✅ Suportado |
-- MAGIC | **Performance** | Calcula sob demanda | Calcula sob demanda | Pré-calculado (rápido) |
-- MAGIC | **Governança** | Forte (definição única) | Moderada | Moderada |
-- MAGIC
-- MAGIC ### Recomendação para o Cliente
-- MAGIC
-- MAGIC Dado que o consumo principal é via **Power BI**:
-- MAGIC 1. Use **Materialized Views** na camada `gold_refined` para alimentar o Power BI (já criadas)
-- MAGIC 2. Use **Views regulares** como definição governada de métricas (alternativa atual)
-- MAGIC 3. Migre para **Metric Views** quando disponível no workspace — a semântica será melhor
-- MAGIC    interpretada pelo Genie e dashboards nativos