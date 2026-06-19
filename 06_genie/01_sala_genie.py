# Databricks notebook source
# MAGIC %md
# MAGIC # Criação de Sala Genie
# MAGIC
# MAGIC ## O que é o Genie?
# MAGIC
# MAGIC Genie é a interface de linguagem natural do Databricks que permite a analistas e usuários
# MAGIC de negócio fazer perguntas em português sobre os dados, sem escrever SQL.
# MAGIC
# MAGIC O Genie usa os **metadados** (COMMENTs em tabelas e colunas) e as **relações** (PK/FK)
# MAGIC para entender o modelo de dados e gerar consultas precisas.
# MAGIC
# MAGIC > Por isso investimos tanto em COMMENTs e constraints no modelo dimensional!
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Passo a Passo: Criando a Sala Genie
# MAGIC
# MAGIC ### 1. Acessar o Genie
# MAGIC - No menu lateral do Databricks, clique em **"Genie"**
# MAGIC - Clique em **"New Genie Space"**
# MAGIC
# MAGIC ### 2. Configurar a Sala
# MAGIC - **Nome:** `Workshop BBTS - Análise de Crédito e Cobrança`
# MAGIC - **SQL Warehouse:** Selecione o warehouse disponível
# MAGIC - **Descrição:**
# MAGIC   > Espaço para análise de operações de crédito, inadimplência, cobrança extrajudicial
# MAGIC   > e performance de agências/correspondentes do banco.
# MAGIC
# MAGIC ### 3. Adicionar Tabelas
# MAGIC Selecione as seguintes tabelas do catálogo `workshop_bbts`:
# MAGIC
# MAGIC **Gold Trusted (modelo dimensional):**
# MAGIC - `gold_trusted.dim_tempo`
# MAGIC - `gold_trusted.dim_municipio`
# MAGIC - `gold_trusted.dim_agencia`
# MAGIC - `gold_trusted.dim_correspondente`
# MAGIC - `gold_trusted.dim_cliente`
# MAGIC - `gold_trusted.fato_operacao_credito`
# MAGIC - `gold_trusted.fato_cobranca`
# MAGIC - `gold_trusted.fato_seguro`
# MAGIC
# MAGIC **Gold Refined (cubos):**
# MAGIC - `gold_refined.mv_credito_por_municipio_mes`
# MAGIC - `gold_refined.mv_inadimplencia_por_agencia`
# MAGIC - `gold_refined.mv_cobranca_recuperacao`
# MAGIC - `gold_refined.mv_perfil_pagador`
# MAGIC - `gold_refined.mv_correspondentes_performance`
# MAGIC
# MAGIC ### 4. Adicionar Instruções
# MAGIC Na seção "General Instructions", adicione:
# MAGIC
# MAGIC ```
# MAGIC Contexto: Este espaço contém dados de um banco brasileiro com foco em operações de crédito,
# MAGIC cobrança extrajudicial, seguros e performance de agências e correspondentes.
# MAGIC
# MAGIC Terminologia:
# MAGIC - "Correspondente" = empresa terceira autorizada a transacionar em nome do banco (ex: lotérica)
# MAGIC - "Inadimplente" = cliente com operação de crédito em atraso
# MAGIC - "Bom pagador" = score de crédito >= 500
# MAGIC - "Mau pagador" = score de crédito < 500
# MAGIC - "Taxa de recuperação" = valor recuperado / valor em dívida
# MAGIC - "Trusted" = camada dimensional (star schema)
# MAGIC - "Refined" = views agregadas prontas para BI
# MAGIC
# MAGIC Preferências:
# MAGIC - Use as tabelas gold_refined (mv_*) para perguntas agregadas
# MAGIC - Use gold_trusted para análises detalhadas (grão transacional)
# MAGIC - Sempre inclua período (ano/mês) nas agregações quando relevante
# MAGIC - Formate valores monetários em R$
# MAGIC ```
# MAGIC
# MAGIC ### 5. Salvar e Testar
# MAGIC Clique em **"Save"** e teste com as perguntas abaixo.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Perguntas de Teste para o Genie

# COMMAND ----------

# MAGIC %md
# MAGIC ### Perguntas sugeridas para demonstrar a sala:
# MAGIC
# MAGIC **Análise Geográfica:**
# MAGIC 1. "Quais são os 10 municípios com maior volume de crédito contratado?"
# MAGIC 2. "Qual a taxa de inadimplência por região do Brasil?"
# MAGIC 3. "Quais UFs concentram mais correspondentes bancários ativos?"
# MAGIC
# MAGIC **Perfil de Pagador:**
# MAGIC 4. "Qual o perfil dos maus pagadores? Mostre por faixa de renda e tipo de pessoa"
# MAGIC 5. "Qual a relação entre score de crédito e inadimplência?"
# MAGIC 6. "Quem são os bons pagadores — qual região e faixa de renda predominam?"
# MAGIC
# MAGIC **Cobrança:**
# MAGIC 7. "Qual canal de cobrança tem a maior taxa de recuperação?"
# MAGIC 8. "Quanto foi recuperado em cobranças no último ano?"
# MAGIC 9. "Qual a efetividade de cobrança por fase?"
# MAGIC
# MAGIC **Correspondentes:**
# MAGIC 10. "Quais correspondentes originaram mais crédito com baixa inadimplência?"
# MAGIC 11. "Qual categoria de correspondente tem melhor performance?"
# MAGIC
# MAGIC **Agências:**
# MAGIC 12. "Top 10 agências com maior taxa de inadimplência"
# MAGIC 13. "Quais agências têm o maior ticket médio de crédito?"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Por que o Genie funciona bem com nosso modelo?
# MAGIC
# MAGIC 1. **COMMENTs descritivos** — O Genie lê os comentários das tabelas e colunas para entender o domínio
# MAGIC 2. **PRIMARY KEY / FOREIGN KEY** — O Genie entende as relações e faz JOINs automaticamente
# MAGIC 3. **Nomes intuitivos** — `fato_operacao_credito`, `dim_cliente`, `taxa_inadimplencia_pct`
# MAGIC 4. **Instruções da sala** — O glossário de termos ajuda a mapear linguagem natural → SQL
# MAGIC 5. **Materialized Views agregadas** — Para perguntas simples, o Genie usa os cubos pré-prontos
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Conclusão
# MAGIC
# MAGIC A sala Genie transforma o modelo dimensional em uma interface conversacional.
# MAGIC O investimento em metadados (COMMENTs), constraints (PK/FK) e nomes claros
# MAGIC não é apenas boa prática de engenharia — é o que viabiliza a inteligência artificial
# MAGIC entender e consultar os dados corretamente.
