# Databricks notebook source
# MAGIC %md
# MAGIC # Modelagem Dimensional — Fundamentos e Boas Práticas
# MAGIC
# MAGIC ## Objetivo
# MAGIC Construir um modelo dimensional (star schema) robusto para alimentar a camada analítica,
# MAGIC permitindo consumo eficiente via Power BI e outras ferramentas de BI.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## O que é Modelagem Dimensional?
# MAGIC
# MAGIC A modelagem dimensional, popularizada por Ralph Kimball, organiza dados para **leitura analítica rápida**.
# MAGIC Diferente da modelagem normalizada (3NF), prioriza:
# MAGIC - Simplicidade de consulta
# MAGIC - Performance em agregações
# MAGIC - Compreensão intuitiva por analistas de negócio
# MAGIC
# MAGIC ### Componentes Fundamentais
# MAGIC
# MAGIC | Componente | Papel | Exemplo |
# MAGIC |------------|-------|---------|
# MAGIC | **Tabela Fato** | Registra eventos/transações mensuráveis | Operação de crédito, cobrança |
# MAGIC | **Tabela Dimensão** | Contexto descritivo dos fatos | Agência, cliente, município |
# MAGIC | **Métricas** | Valores numéricos agregáveis | Valor contratado, taxa de juros |
# MAGIC | **Chaves** | Ligação entre fatos e dimensões | FK para dim_cliente, dim_agencia |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Star Schema vs Snowflake Schema
# MAGIC
# MAGIC ### Star Schema (Estrela)
# MAGIC ```
# MAGIC                    ┌──────────────┐
# MAGIC                    │ dim_municipio│
# MAGIC                    └──────┬───────┘
# MAGIC                           │
# MAGIC ┌──────────────┐   ┌─────┴────────────┐   ┌──────────────────┐
# MAGIC │ dim_cliente  ├───┤ fato_op_credito   ├───┤ dim_correspondente│
# MAGIC └──────────────┘   └─────┬────────────┘   └──────────────────┘
# MAGIC                           │
# MAGIC                    ┌──────┴───────┐
# MAGIC                    │  dim_tempo   │
# MAGIC                    └──────────────┘
# MAGIC ```
# MAGIC
# MAGIC **Star Schema:**
# MAGIC - Dimensões desnormalizadas (uma tabela por dimensão)
# MAGIC - Menos JOINs nas consultas
# MAGIC - Ideal para Power BI e ferramentas de BI
# MAGIC
# MAGIC **Snowflake Schema:**
# MAGIC - Dimensões normalizadas (ex: municipio → UF → região em tabelas separadas)
# MAGIC - Mais JOINs, menor redundância
# MAGIC - Raramente justificado em ambientes analíticos modernos
# MAGIC
# MAGIC **Recomendação:** Para a camada Gold/Trusted, utilize **Star Schema**. O Power BI performa melhor com menos JOINs.

# COMMAND ----------

# MAGIC %md
# MAGIC ![Modelo Dimensional - Databricks](https://www.databricks.com/wp-content/uploads/2022/06/db-241-blog-img-2.png)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chaves: Surrogate vs Natural
# MAGIC
# MAGIC | Tipo | Descrição | Exemplo | Quando Usar |
# MAGIC |------|-----------|---------|-------------|
# MAGIC | **Natural Key** | Identificador de negócio | CPF, CNPJ, código agência | Quando é estável e único |
# MAGIC | **Surrogate Key** | Chave artificial (sequencial/hash) | `cliente_sk` (INT) | Quando a natural key muda ou não existe |
# MAGIC
# MAGIC ### Boas Práticas
# MAGIC - Use **surrogate keys** nas dimensões quando há possibilidade de SCD (Slowly Changing Dimensions)
# MAGIC - Mantenha a **natural key** como atributo da dimensão (para rastreabilidade)
# MAGIC - Em Databricks, use `BIGINT GENERATED ALWAYS AS IDENTITY` para surrogate keys

# COMMAND ----------

# MAGIC %md
# MAGIC ## Slowly Changing Dimensions (SCD)
# MAGIC
# MAGIC Dimensões mudam ao longo do tempo. Como tratar?
# MAGIC
# MAGIC | Tipo | Comportamento | Exemplo |
# MAGIC |------|---------------|---------|
# MAGIC | **SCD Tipo 1** | Sobrescreve o valor antigo | Correção de nome de agência |
# MAGIC | **SCD Tipo 2** | Cria nova versão (histórico) | Mudança de faixa de risco do cliente |
# MAGIC
# MAGIC ### SCD Tipo 2 em Databricks (Declarative Pipelines)
# MAGIC
# MAGIC ```sql
# MAGIC CREATE OR REFRESH STREAMING TABLE dim_cliente
# MAGIC AS SELECT * FROM STREAM(silver.clientes)
# MAGIC KEYS (cliente_id)
# MAGIC SEQUENCE BY data_atualizacao
# MAGIC STORED AS SCD TYPE 2;
# MAGIC ```
# MAGIC
# MAGIC Databricks gerencia automaticamente as colunas `__start_at` e `__end_at`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## CONSTRAINTS Declarativas no Databricks
# MAGIC
# MAGIC Databricks suporta **PRIMARY KEY** e **FOREIGN KEY** como constraints informativas (não enforced).
# MAGIC
# MAGIC ### Para que servem se não são enforced?
# MAGIC 1. **Documentação** — Autodescrevem o modelo relacional
# MAGIC 2. **Otimização** — O otimizador de queries pode usar PKs/FKs para eliminar JOINs desnecessários
# MAGIC 3. **Ferramentas de BI** — Power BI detecta relações automaticamente via FK
# MAGIC 4. **Governança** — Lineage e catálogo mostram dependências
# MAGIC
# MAGIC ### Sintaxe
# MAGIC ```sql
# MAGIC CREATE TABLE gold_trusted.dim_agencia (
# MAGIC   agencia_sk BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC   codigo_agencia STRING NOT NULL,
# MAGIC   nome_agencia STRING,
# MAGIC   CONSTRAINT pk_dim_agencia PRIMARY KEY (agencia_sk)
# MAGIC )
# MAGIC COMMENT 'Dimensão de agências bancárias';
# MAGIC
# MAGIC CREATE TABLE gold_trusted.fato_operacao_credito (
# MAGIC   operacao_id BIGINT,
# MAGIC   agencia_sk BIGINT,
# MAGIC   CONSTRAINT fk_agencia FOREIGN KEY (agencia_sk) REFERENCES gold_trusted.dim_agencia(agencia_sk)
# MAGIC );
# MAGIC ```
# MAGIC
# MAGIC > **Importante:** A integridade referencial deve ser garantida pelo **pipeline** (expectations + lógica de transformação), não pela constraint em si.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Metadados: COMMENTs como Documentação Viva
# MAGIC
# MAGIC No Unity Catalog, metadados são cidadãos de primeira classe. Todo asset deve ter:
# MAGIC
# MAGIC ```sql
# MAGIC -- Tabela
# MAGIC COMMENT ON TABLE gold_trusted.dim_cliente IS
# MAGIC   'Dimensão de clientes - contém atributos descritivos para análise de crédito e perfil de pagamento';
# MAGIC
# MAGIC -- Coluna
# MAGIC ALTER TABLE gold_trusted.dim_cliente
# MAGIC   ALTER COLUMN score_credito COMMENT 'Score de crédito do cliente (0 a 1000). Fonte: bureau externo';
# MAGIC ```
# MAGIC
# MAGIC ### Por que isso importa?
# MAGIC - **Genie** usa COMMENTs para entender contexto e responder perguntas
# MAGIC - **Unity Catalog** exibe descrições no catálogo
# MAGIC - **Lineage** fica mais legível
# MAGIC - Reduz dependência de documentação externa

# COMMAND ----------

# MAGIC %md
# MAGIC ## Arquitetura no Contexto do Workshop
# MAGIC
# MAGIC ```
# MAGIC ┌─────────────────────────────────────────────────────────────────────────┐
# MAGIC │                        PIPELINE DECLARATIVO (SDP)                        │
# MAGIC │                                                                          │
# MAGIC │  ┌─────────┐    ┌──────────┐    ┌───────────────────────────────────┐   │
# MAGIC │  │  FONTE  │───▶│  BRONZE  │───▶│             SILVER                │   │
# MAGIC │  │(gerado) │    │(ingestão)│    │ (limpeza, dedup, padronização)    │   │
# MAGIC │  └─────────┘    └──────────┘    └───────────────┬───────────────────┘   │
# MAGIC │                                                  │                       │
# MAGIC │                           ┌─────────────────────┴──────────────────┐    │
# MAGIC │                           ▼                                         ▼    │
# MAGIC │              ┌──────────────────────┐              ┌──────────────────┐  │
# MAGIC │              │    GOLD TRUSTED      │              │   GOLD REFINED   │  │
# MAGIC │              │   (Star Schema)      │              │ (Cubo/MV p/ BI)  │  │
# MAGIC │              │                      │              │                  │  │
# MAGIC │              │ • dim_tempo          │              │ • mv_credito_mun │  │
# MAGIC │              │ • dim_municipio      │──────────────▶ • mv_inadimpl    │  │
# MAGIC │              │ • dim_agencia        │              │ • mv_cobranca    │  │
# MAGIC │              │ • dim_correspondente │              │ • mv_perfil_pgdr │  │
# MAGIC │              │ • dim_cliente        │              │                  │  │
# MAGIC │              │ • fato_op_credito    │              └────────┬─────────┘  │
# MAGIC │              │ • fato_cobranca      │                       │            │
# MAGIC │              │ • fato_seguro        │                       │            │
# MAGIC │              └──────────────────────┘                       │            │
# MAGIC │                                                             │            │
# MAGIC └─────────────────────────────────────────────────────────────┼────────────┘
# MAGIC                                                               │
# MAGIC                                                               ▼
# MAGIC                                                   ┌────────────────────┐
# MAGIC                                                   │     POWER BI       │
# MAGIC                                                   │   (Consumo Final)  │
# MAGIC                                                   └────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC ### Camada Trusted vs Refined
# MAGIC
# MAGIC | Camada | Propósito | Formato | Consumidor |
# MAGIC |--------|-----------|---------|------------|
# MAGIC | **Gold Trusted** | Modelo dimensional canônico | Star Schema (fatos + dims) | Analistas avançados, Genie |
# MAGIC | **Gold Refined** | Visão de cubo pré-agregada | Materialized Views | Power BI, dashboards |
# MAGIC
# MAGIC A separação permite que o modelo dimensional seja a **fonte da verdade**, enquanto as views
# MAGIC materializadas otimizam o consumo para casos de uso específicos (Power BI não precisa fazer JOINs pesados).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Próximo Passo
# MAGIC
# MAGIC Agora que entendemos os fundamentos, vamos:
# MAGIC 1. **Gerar dados sintéticos** representativos dos domínios do negócio
# MAGIC 2. **Construir o pipeline declarativo** implementando toda essa teoria em SQL
# MAGIC
# MAGIC Prossiga para: `02_dados_sinteticos/01_gerar_dados`