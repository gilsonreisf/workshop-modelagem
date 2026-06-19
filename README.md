# Workshop BBTS — Modelagem Dimensional e Boas Práticas de Dados

## Objetivo

Workshop hands-on de 2 horas sobre modelagem dimensional utilizando Databricks, com foco em:
- Construção de Star Schema (camada Gold Trusted)
- Visão de cubo analítico para Power BI (camada Gold Refined)
- Qualidade de dados com Expectations
- Pipeline declarativo (Lakeflow/SDP)
- Genie para consultas em linguagem natural

## Pré-requisitos

- Acesso ao workspace Databricks
- SQL Warehouse disponível
- Permissão para criar catálogos no Unity Catalog
- Biblioteca `faker` instalada no cluster (para geração de dados)

## Parametrização

Todos os notebooks utilizam widgets parametrizáveis. O parâmetro principal é:

| Parâmetro | Padrão | Descrição |
|-----------|--------|-----------|
| `catalogo` | `workshop_bbts` | Nome do catálogo Unity Catalog |
| `schema_fonte` | `fonte` | Schema dos dados brutos |
| `schema_bronze` | `bronze` | Schema da camada de ingestão |
| `schema_silver` | `silver` | Schema da camada de limpeza |
| `schema_gold_trusted` | `gold_trusted` | Schema do modelo dimensional |
| `schema_gold_refined` | `gold_refined` | Schema das views agregadas |

Para usar em seu ambiente, altere apenas o widget `catalogo` no notebook `00_setup`.

## Ordem de Execução

| # | Notebook | Tipo | Duração |
|---|----------|------|---------|
| 1 | `00_setup/00_parametros_e_catalogo.py` | Executar no cluster | 2 min |
| 2 | `01_teoria/01_modelagem_dimensional.py` | Apresentação (markdown) | 25 min |
| 3 | `02_dados_sinteticos/01_gerar_dados.py` | Executar no cluster | 10 min |
| 4 | `03_pipeline/01_bronze.sql` | Configurar no pipeline SDP | — |
| 5 | `03_pipeline/02_silver.sql` | Configurar no pipeline SDP | — |
| 6 | `03_pipeline/03_dimensoes.sql` | Configurar no pipeline SDP | — |
| 7 | `03_pipeline/04_fatos.sql` | Configurar no pipeline SDP | — |
| 8 | `03_pipeline/05_refined.sql` | Configurar no pipeline SDP | — |
| — | *Executar pipeline no Lakeflow* | Via UI | 15 min |
| 9 | `04_qualidade/01_explicacao_expectations.py` | Apresentação + demo | 15 min |
| 10 | `05_metric_views/01_metric_views_extra.sql` | Executar (extra) | 10 min |
| 11 | `06_genie/01_sala_genie.py` | Guia + demo ao vivo | 10 min |
| 12 | `07_lakeflow/01_instrucoes_lakeflow_designer.py` | Guia visual | 10 min |

**Tempo total estimado:** ~2 horas

## Estrutura do Modelo Dimensional

```
                   ┌──────────────┐
                   │ dim_municipio│
                   └──────┬───────┘
                          │
┌──────────────┐   ┌─────┴────────────┐   ┌──────────────────┐
│ dim_cliente  ├───┤ fato_op_credito   ├───┤ dim_correspondente│
└──────────────┘   └─────┬────────────┘   └──────────────────┘
                          │
                   ┌──────┴───────┐
                   │  dim_tempo   │
                   └──────────────┘
```

### Schemas

- **fonte** — Dados brutos gerados sinteticamente
- **bronze** — Streaming Tables (ingestão via pipeline)
- **silver** — Materialized Views com limpeza + Expectations
- **gold_trusted** — Star Schema (dimensões + fatos com PK/FK)
- **gold_refined** — Materialized Views agregadas (cubo para Power BI)

## Volume de Dados

| Tabela | Registros |
|--------|-----------|
| Municípios | ~5.500 |
| Agências | ~5.000 |
| Correspondentes | 2.000 |
| Clientes | 50.000 |
| Operações de Crédito | 100.000 |
| Cobranças | ~30.000 |
| Seguros | 40.000 |
| Transações Financeiras | 200.000 |
| Auditoria | 20.000 |
| **Total** | **~450.000** |

## Tecnologias Demonstradas

- Unity Catalog (catálogo, schemas, metadados, COMMENTs)
- Spark Declarative Pipelines (SDP / DLT)
- Expectations (qualidade de dados)
- Materialized Views
- PRIMARY KEY / FOREIGN KEY (constraints declarativas)
- Metric Views
- Genie (linguagem natural sobre dados)
- Lakeflow Designer (visualização de pipeline)
