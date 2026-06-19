# Databricks notebook source
# MAGIC %md
# MAGIC # Workshop BBTS — Setup Inicial
# MAGIC
# MAGIC Este notebook cria a infraestrutura base do workshop:
# MAGIC - Catálogo Unity Catalog
# MAGIC - Schemas para cada camada da arquitetura medalhão
# MAGIC
# MAGIC **Parametrização:** Altere os widgets abaixo para adequar ao seu ambiente.

# COMMAND ----------

dbutils.widgets.text("catalogo", "workshop_bbts", "Nome do Catálogo")
dbutils.widgets.text("schema_fonte", "fonte", "Schema - Dados Fonte")
dbutils.widgets.text("schema_bronze", "bronze", "Schema - Bronze")
dbutils.widgets.text("schema_silver", "silver", "Schema - Silver")
dbutils.widgets.text("schema_gold_trusted", "gold_trusted", "Schema - Gold Trusted")
dbutils.widgets.text("schema_gold_refined", "gold_refined", "Schema - Gold Refined")

# COMMAND ----------

catalogo = dbutils.widgets.get("catalogo")
schema_fonte = dbutils.widgets.get("schema_fonte")
schema_bronze = dbutils.widgets.get("schema_bronze")
schema_silver = dbutils.widgets.get("schema_silver")
schema_gold_trusted = dbutils.widgets.get("schema_gold_trusted")
schema_gold_refined = dbutils.widgets.get("schema_gold_refined")

print(f"Catálogo: {catalogo}")
print(f"Schemas: {schema_fonte}, {schema_bronze}, {schema_silver}, {schema_gold_trusted}, {schema_gold_refined}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Criação do Catálogo

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalogo}")
spark.sql(f"COMMENT ON CATALOG {catalogo} IS 'Workshop BBTS - Modelagem Dimensional e Boas Práticas de Dados'")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Criação dos Schemas

# COMMAND ----------

schemas = {
    schema_fonte: "Dados brutos gerados sinteticamente - fonte de ingestão para o pipeline",
    schema_bronze: "Camada bronze - ingestão crua via Streaming Tables",
    schema_silver: "Camada silver - dados limpos e padronizados",
    schema_gold_trusted: "Camada gold trusted - modelo dimensional (star schema)",
    schema_gold_refined: "Camada gold refined - visões agregadas para consumo analítico (Power BI)",
}

for schema, descricao in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalogo}.{schema}")
    spark.sql(f"COMMENT ON SCHEMA {catalogo}.{schema} IS '{descricao}'")
    print(f"Schema criado: {catalogo}.{schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validação
# MAGIC
# MAGIC Listando schemas criados no catálogo:

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {catalogo}"))

# COMMAND ----------

# MAGIC %md
# MAGIC **Setup concluído.** Prossiga para o notebook de teoria (`01_teoria/01_modelagem_dimensional`).
