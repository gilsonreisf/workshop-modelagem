# Databricks notebook source
# MAGIC %md
# MAGIC # Geração de Dados Sintéticos
# MAGIC
# MAGIC Este notebook gera dados representativos para os domínios:
# MAGIC - Municípios e Agências
# MAGIC - Correspondentes Bancários
# MAGIC - Clientes (com perfil de pagador)
# MAGIC - Operações de Crédito
# MAGIC - Cobrança Extrajudicial
# MAGIC - Seguros
# MAGIC - Transações Financeiras
# MAGIC - Auditoria
# MAGIC
# MAGIC Os dados são gravados no schema `fonte` como ponto de partida do pipeline.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parametrização

# COMMAND ----------

dbutils.widgets.text("catalogo", "workshop_bbts", "Nome do Catálogo")
dbutils.widgets.text("schema_fonte", "fonte", "Schema - Dados Fonte")

catalogo = dbutils.widgets.get("catalogo")
schema_fonte = dbutils.widgets.get("schema_fonte")
target = f"{catalogo}.{schema_fonte}"

print(f"Destino dos dados: {target}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Imports e Configuração

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import *
from faker import Faker
import random
import numpy as np
from datetime import date, timedelta

fake = Faker("pt_BR")
Faker.seed(42)
random.seed(42)
np.random.seed(42)

spark.sql(f"USE CATALOG {catalogo}")
spark.sql(f"USE SCHEMA {schema_fonte}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Municípios
# MAGIC
# MAGIC Gerando ~5.500 municípios com distribuição realista por UF e região.

# COMMAND ----------

ufs_regioes = {
    "AC": ("Norte", 22), "AL": ("Nordeste", 102), "AM": ("Norte", 62), "AP": ("Norte", 16),
    "BA": ("Nordeste", 417), "CE": ("Nordeste", 184), "DF": ("Centro-Oeste", 1), "ES": ("Sudeste", 78),
    "GO": ("Centro-Oeste", 246), "MA": ("Nordeste", 217), "MG": ("Sudeste", 853), "MS": ("Centro-Oeste", 79),
    "MT": ("Centro-Oeste", 141), "PA": ("Norte", 144), "PB": ("Nordeste", 223), "PE": ("Nordeste", 185),
    "PI": ("Nordeste", 224), "PR": ("Sul", 399), "RJ": ("Sudeste", 92), "RN": ("Nordeste", 167),
    "RO": ("Norte", 52), "RR": ("Norte", 15), "RS": ("Sul", 497), "SC": ("Sul", 295),
    "SE": ("Nordeste", 75), "SP": ("Sudeste", 645), "TO": ("Norte", 139),
}

municipios_data = []
municipio_id = 1

for uf, (regiao, qtd) in ufs_regioes.items():
    for i in range(qtd):
        pop = int(np.random.lognormal(mean=9.5, sigma=1.5))
        pop = max(1000, min(pop, 12_000_000))
        municipios_data.append({
            "municipio_id": municipio_id,
            "nome_municipio": fake.city(),
            "codigo_ibge": f"{municipio_id:07d}",
            "uf": uf,
            "regiao": regiao,
            "populacao_estimada": pop,
            "latitude": float(round(fake.latitude(), 6)),
            "longitude": float(round(fake.longitude(), 6)),
        })
        municipio_id += 1

schema_municipios = StructType([
    StructField("municipio_id", IntegerType(), nullable=False),
    StructField("nome_municipio", StringType(), nullable=False),
    StructField("codigo_ibge", StringType(), nullable=False),
    StructField("uf", StringType(), nullable=False),
    StructField("regiao", StringType(), nullable=False),
    StructField("populacao_estimada", IntegerType(), nullable=False),
    StructField("latitude", DoubleType(), nullable=False),
    StructField("longitude", DoubleType(), nullable=False),
])

df_municipios = spark.createDataFrame(municipios_data, schema=schema_municipios)
df_municipios.write.mode("overwrite").saveAsTable(f"{target}.municipios")
print(f"Municípios gerados: {df_municipios.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Agências
# MAGIC
# MAGIC ~5.000 agências distribuídas por município (mais agências em municípios populosos).

# COMMAND ----------

municipios_para_agencias = df_municipios.select("municipio_id", "populacao_estimada").collect()

agencias_data = []
agencia_id = 1
tipos_agencia = ["Agência Completa", "Posto de Atendimento", "Agência Digital", "Agência Empresarial"]
status_agencia = ["Ativa", "Ativa", "Ativa", "Ativa", "Temporariamente Fechada", "Em Reforma"]

for row in municipios_para_agencias:
    n_agencias = max(1, int(row.populacao_estimada / 50000))
    n_agencias = min(n_agencias, 15)
    if random.random() < 0.3:
        n_agencias = 0
    for _ in range(n_agencias):
        agencias_data.append({
            "agencia_id": agencia_id,
            "codigo_agencia": f"AG{agencia_id:05d}",
            "nome_agencia": f"Ag. {fake.street_name()}",
            "tipo_agencia": random.choice(tipos_agencia),
            "municipio_id": row.municipio_id,
            "status": random.choice(status_agencia),
            "data_abertura": fake.date_between(start_date=date(2000, 1, 1), end_date=date(2023, 6, 30)),
            "gerente_responsavel": fake.name(),
        })
        agencia_id += 1
        if agencia_id > 5000:
            break
    if agencia_id > 5000:
        break

schema_agencias = StructType([
    StructField("agencia_id", IntegerType(), nullable=False),
    StructField("codigo_agencia", StringType(), nullable=False),
    StructField("nome_agencia", StringType(), nullable=False),
    StructField("tipo_agencia", StringType(), nullable=False),
    StructField("municipio_id", IntegerType(), nullable=False),
    StructField("status", StringType(), nullable=False),
    StructField("data_abertura", DateType(), nullable=False),
    StructField("gerente_responsavel", StringType(), nullable=False),
])

df_agencias = spark.createDataFrame(agencias_data, schema=schema_agencias)
df_agencias.write.mode("overwrite").saveAsTable(f"{target}.agencias")
print(f"Agências geradas: {df_agencias.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Correspondentes Bancários
# MAGIC
# MAGIC ~2.000 empresas autorizadas a transacionar em nome do banco.

# COMMAND ----------

categorias_correspondente = [
    "Lotérica", "Supermercado", "Farmácia", "Posto de Combustível",
    "Loja de Conveniência", "Papelaria", "Fintech Parceira"
]

correspondentes_data = []
mun_ids = [row.municipio_id for row in municipios_para_agencias]

for i in range(1, 2001):
    correspondentes_data.append({
        "correspondente_id": i,
        "razao_social": fake.company(),
        "cnpj": fake.cnpj(),
        "categoria": random.choice(categorias_correspondente),
        "municipio_id": random.choice(mun_ids),
        "status": random.choices(["Ativo", "Suspenso", "Inativo"], weights=[85, 10, 5])[0],
        "data_credenciamento": fake.date_between(start_date=date(2010, 1, 1), end_date=date(2024, 1, 1)),
        "limite_transacional_diario": round(random.uniform(5000, 500000), 2),
    })

schema_correspondentes = StructType([
    StructField("correspondente_id", IntegerType(), nullable=False),
    StructField("razao_social", StringType(), nullable=False),
    StructField("cnpj", StringType(), nullable=False),
    StructField("categoria", StringType(), nullable=False),
    StructField("municipio_id", IntegerType(), nullable=False),
    StructField("status", StringType(), nullable=False),
    StructField("data_credenciamento", DateType(), nullable=False),
    StructField("limite_transacional_diario", DoubleType(), nullable=False),
])

df_correspondentes = spark.createDataFrame(correspondentes_data, schema=schema_correspondentes)
df_correspondentes.write.mode("overwrite").saveAsTable(f"{target}.correspondentes")
print(f"Correspondentes gerados: {df_correspondentes.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Clientes
# MAGIC
# MAGIC ~50.000 clientes com perfil de risco e score de crédito correlacionados.

# COMMAND ----------

faixas_renda = ["Até 2 SM", "2 a 5 SM", "5 a 10 SM", "10 a 20 SM", "Acima de 20 SM"]
pesos_renda = [30, 35, 20, 10, 5]

clientes_data = []
agencia_ids = [row.agencia_id for row in df_agencias.select("agencia_id").collect()]

for i in range(1, 50001):
    tipo = random.choices(["PF", "PJ"], weights=[85, 15])[0]
    faixa = random.choices(faixas_renda, weights=pesos_renda)[0]

    # Score correlacionado com faixa de renda
    base_score = {"Até 2 SM": 350, "2 a 5 SM": 450, "5 a 10 SM": 550, "10 a 20 SM": 650, "Acima de 20 SM": 750}
    score = int(np.clip(np.random.normal(base_score[faixa], 100), 0, 1000))

    classificacao = "Bom Pagador" if score >= 500 else "Mau Pagador"

    clientes_data.append({
        "cliente_id": i,
        "tipo_pessoa": tipo,
        "documento": fake.cpf() if tipo == "PF" else fake.cnpj(),
        "nome": fake.name() if tipo == "PF" else fake.company(),
        "data_nascimento": fake.date_of_birth(minimum_age=18, maximum_age=80) if tipo == "PF" else None,
        "faixa_renda": faixa,
        "score_credito": score,
        "classificacao_pagador": classificacao,
        "agencia_id": random.choice(agencia_ids),
        "data_cadastro": fake.date_between(start_date=date(2005, 1, 1), end_date=date(2024, 6, 1)),
        "uf_residencia": random.choice(list(ufs_regioes.keys())),
    })

schema_clientes = StructType([
    StructField("cliente_id", IntegerType(), nullable=False),
    StructField("tipo_pessoa", StringType(), nullable=False),
    StructField("documento", StringType(), nullable=False),
    StructField("nome", StringType(), nullable=False),
    StructField("data_nascimento", DateType(), nullable=True),
    StructField("faixa_renda", StringType(), nullable=False),
    StructField("score_credito", IntegerType(), nullable=False),
    StructField("classificacao_pagador", StringType(), nullable=False),
    StructField("agencia_id", IntegerType(), nullable=False),
    StructField("data_cadastro", DateType(), nullable=False),
    StructField("uf_residencia", StringType(), nullable=False),
])

df_clientes = spark.createDataFrame(clientes_data, schema=schema_clientes)
df_clientes.write.mode("overwrite").saveAsTable(f"{target}.clientes")
print(f"Clientes gerados: {df_clientes.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Operações de Crédito
# MAGIC
# MAGIC ~100.000 contratos de crédito. Inadimplência correlacionada com score baixo.

# COMMAND ----------

produtos_credito = [
    "Crédito Pessoal", "Crédito Consignado", "Financiamento Imobiliário",
    "Financiamento Veicular", "Capital de Giro", "Antecipação de Recebíveis"
]

clientes_info = df_clientes.select("cliente_id", "score_credito", "agencia_id").collect()

operacoes_data = []
data_inicio = date(2021, 1, 1)
data_fim = date(2024, 6, 30)

for i in range(1, 100001):
    cliente = random.choice(clientes_info)
    score = cliente.score_credito

    # Probabilidade de inadimplência inversamente proporcional ao score
    prob_inadimplencia = max(0.02, 1 - (score / 1000))
    inadimplente = random.random() < prob_inadimplencia * 0.4

    prazo = random.choice([6, 12, 18, 24, 36, 48, 60, 72, 84, 96, 120])
    valor = round(np.random.lognormal(mean=9, sigma=1.2), 2)
    valor = max(500, min(valor, 2_000_000))
    taxa = round(random.uniform(0.8, 3.5), 4)
    data_contratacao = fake.date_between(start_date=data_inicio, end_date=data_fim)
    dias_atraso = 0 if not inadimplente else random.randint(1, 365)

    correspondente_id = random.choice(range(1, 2001)) if random.random() < 0.3 else None

    operacoes_data.append({
        "operacao_id": i,
        "cliente_id": cliente.cliente_id,
        "agencia_id": cliente.agencia_id,
        "correspondente_id": correspondente_id,
        "produto_credito": random.choice(produtos_credito),
        "valor_contratado": valor,
        "valor_parcela": round(valor / prazo * (1 + taxa / 100), 2),
        "prazo_meses": prazo,
        "taxa_juros_mensal": taxa,
        "data_contratacao": data_contratacao,
        "data_vencimento_final": data_contratacao + timedelta(days=prazo * 30),
        "status": "Inadimplente" if inadimplente else random.choices(
            ["Em dia", "Quitado"], weights=[60, 40]
        )[0],
        "dias_atraso": dias_atraso,
    })

schema_operacoes = StructType([
    StructField("operacao_id", IntegerType(), nullable=False),
    StructField("cliente_id", IntegerType(), nullable=False),
    StructField("agencia_id", IntegerType(), nullable=False),
    StructField("correspondente_id", IntegerType(), nullable=True),
    StructField("produto_credito", StringType(), nullable=False),
    StructField("valor_contratado", DoubleType(), nullable=False),
    StructField("valor_parcela", DoubleType(), nullable=False),
    StructField("prazo_meses", IntegerType(), nullable=False),
    StructField("taxa_juros_mensal", DoubleType(), nullable=False),
    StructField("data_contratacao", DateType(), nullable=False),
    StructField("data_vencimento_final", DateType(), nullable=False),
    StructField("status", StringType(), nullable=False),
    StructField("dias_atraso", IntegerType(), nullable=False),
])

df_operacoes = spark.createDataFrame(operacoes_data, schema=schema_operacoes)
df_operacoes.write.mode("overwrite").saveAsTable(f"{target}.operacoes_credito")
print(f"Operações de crédito geradas: {df_operacoes.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Cobrança Extrajudicial
# MAGIC
# MAGIC ~30.000 ações de cobrança derivadas de operações inadimplentes.

# COMMAND ----------

operacoes_inadimplentes = df_operacoes.filter(F.col("status") == "Inadimplente") \
    .select("operacao_id", "cliente_id", "valor_contratado", "dias_atraso").collect()

fases_cobranca = ["Notificação", "Negociação", "Acordo", "Protesto", "Encerrado"]
canais_cobranca = ["Telefone", "SMS", "E-mail", "Carta", "WhatsApp", "Presencial"]

cobrancas_data = []
cobranca_id = 1

for op in operacoes_inadimplentes:
    n_acoes = random.randint(1, 5)
    for _ in range(n_acoes):
        valor_divida = round(op.valor_contratado * random.uniform(0.1, 0.8), 2)
        recuperou = random.random() < 0.35
        valor_recuperado = round(valor_divida * random.uniform(0.3, 1.0), 2) if recuperou else 0.0

        cobrancas_data.append({
            "cobranca_id": cobranca_id,
            "operacao_id": op.operacao_id,
            "cliente_id": op.cliente_id,
            "valor_divida": valor_divida,
            "valor_recuperado": valor_recuperado,
            "fase_cobranca": random.choice(fases_cobranca),
            "canal_cobranca": random.choice(canais_cobranca),
            "data_acao": fake.date_between(start_date=date(2022, 1, 1), end_date=date(2024, 6, 30)),
            "resultado": "Recuperado" if recuperou else random.choice(["Sem contato", "Recusado", "Em negociação"]),
        })
        cobranca_id += 1
        if cobranca_id > 30000:
            break
    if cobranca_id > 30000:
        break

schema_cobrancas = StructType([
    StructField("cobranca_id", IntegerType(), nullable=False),
    StructField("operacao_id", IntegerType(), nullable=False),
    StructField("cliente_id", IntegerType(), nullable=False),
    StructField("valor_divida", DoubleType(), nullable=False),
    StructField("valor_recuperado", DoubleType(), nullable=False),
    StructField("fase_cobranca", StringType(), nullable=False),
    StructField("canal_cobranca", StringType(), nullable=False),
    StructField("data_acao", DateType(), nullable=False),
    StructField("resultado", StringType(), nullable=False),
])

df_cobrancas = spark.createDataFrame(cobrancas_data, schema=schema_cobrancas)
df_cobrancas.write.mode("overwrite").saveAsTable(f"{target}.cobrancas")
print(f"Cobranças geradas: {df_cobrancas.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Seguros
# MAGIC
# MAGIC ~40.000 apólices vinculadas a operações de crédito.

# COMMAND ----------

tipos_seguro = ["Prestamista", "Residencial", "Veicular", "Vida", "Empresarial"]
seguradoras = ["Brasilseg", "BB Seguros", "Mapfre BB", "Aliança do Brasil", "BB Previdência"]

operacoes_ids = [row.operacao_id for row in df_operacoes.select("operacao_id").collect()]

seguros_data = []
for i in range(1, 40001):
    vigencia_inicio = fake.date_between(start_date=date(2021, 1, 1), end_date=date(2024, 1, 1))
    vigencia_meses = random.choice([12, 24, 36, 48, 60])
    premio = round(np.random.lognormal(mean=6, sigma=1), 2)
    premio = max(50, min(premio, 50000))
    sinistro = random.random() < 0.08

    seguros_data.append({
        "seguro_id": i,
        "operacao_id": random.choice(operacoes_ids) if random.random() < 0.7 else None,
        "cliente_id": random.randint(1, 50000),
        "tipo_seguro": random.choice(tipos_seguro),
        "seguradora": random.choice(seguradoras),
        "premio_mensal": premio,
        "valor_cobertura": round(premio * random.uniform(50, 200), 2),
        "data_inicio_vigencia": vigencia_inicio,
        "data_fim_vigencia": vigencia_inicio + timedelta(days=vigencia_meses * 30),
        "status_apolice": random.choices(["Ativa", "Cancelada", "Vencida", "Sinistro"], weights=[60, 15, 20, 5])[0],
        "houve_sinistro": sinistro,
        "valor_sinistro": round(premio * random.uniform(10, 100), 2) if sinistro else 0.0,
    })

schema_seguros = StructType([
    StructField("seguro_id", IntegerType(), nullable=False),
    StructField("operacao_id", IntegerType(), nullable=True),
    StructField("cliente_id", IntegerType(), nullable=False),
    StructField("tipo_seguro", StringType(), nullable=False),
    StructField("seguradora", StringType(), nullable=False),
    StructField("premio_mensal", DoubleType(), nullable=False),
    StructField("valor_cobertura", DoubleType(), nullable=False),
    StructField("data_inicio_vigencia", DateType(), nullable=False),
    StructField("data_fim_vigencia", DateType(), nullable=False),
    StructField("status_apolice", StringType(), nullable=False),
    StructField("houve_sinistro", BooleanType(), nullable=False),
    StructField("valor_sinistro", DoubleType(), nullable=False),
])

df_seguros = spark.createDataFrame(seguros_data, schema=schema_seguros)
df_seguros.write.mode("overwrite").saveAsTable(f"{target}.seguros")
print(f"Seguros gerados: {df_seguros.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Transações Financeiras
# MAGIC
# MAGIC ~200.000 movimentações por agência e correspondente.

# COMMAND ----------

tipos_transacao = [
    "Depósito", "Saque", "Transferência", "Pagamento de Boleto",
    "PIX Enviado", "PIX Recebido", "TED", "DOC", "Débito Automático"
]

transacoes_data = []
correspondente_ids = list(range(1, 2001))

for i in range(1, 200001):
    via_correspondente = random.random() < 0.35
    valor = round(np.random.lognormal(mean=6, sigma=1.8), 2)
    valor = max(10, min(valor, 500000))

    transacoes_data.append({
        "transacao_id": i,
        "cliente_id": random.randint(1, 50000),
        "agencia_id": random.choice(agencia_ids),
        "correspondente_id": random.choice(correspondente_ids) if via_correspondente else None,
        "tipo_transacao": random.choice(tipos_transacao),
        "valor": valor,
        "data_transacao": fake.date_between(start_date=date(2021, 1, 1), end_date=date(2024, 6, 30)),
        "hora_transacao": fake.time(),
        "canal": "Correspondente" if via_correspondente else random.choice(["App", "Internet Banking", "Caixa", "ATM"]),
    })

schema_transacoes = StructType([
    StructField("transacao_id", IntegerType(), nullable=False),
    StructField("cliente_id", IntegerType(), nullable=False),
    StructField("agencia_id", IntegerType(), nullable=False),
    StructField("correspondente_id", IntegerType(), nullable=True),
    StructField("tipo_transacao", StringType(), nullable=False),
    StructField("valor", DoubleType(), nullable=False),
    StructField("data_transacao", DateType(), nullable=False),
    StructField("hora_transacao", StringType(), nullable=False),
    StructField("canal", StringType(), nullable=False),
])

df_transacoes = spark.createDataFrame(transacoes_data, schema=schema_transacoes)
df_transacoes.write.mode("overwrite").saveAsTable(f"{target}.transacoes_financeiras")
print(f"Transações financeiras geradas: {df_transacoes.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Auditoria
# MAGIC
# MAGIC ~20.000 registros de eventos de compliance e auditoria.

# COMMAND ----------

tipos_evento = [
    "Acesso não autorizado", "Alteração cadastral", "Transação suspeita",
    "Limite excedido", "Falha de autenticação", "Operação fora de horário",
    "Divergência documental", "Tentativa de fraude", "Compliance check"
]

severidades = ["Baixa", "Média", "Alta", "Crítica"]
pesos_severidade = [40, 35, 20, 5]
status_auditoria = ["Aberto", "Em análise", "Resolvido", "Escalado"]

auditoria_data = []
for i in range(1, 20001):
    auditoria_data.append({
        "auditoria_id": i,
        "tipo_evento": random.choice(tipos_evento),
        "severidade": random.choices(severidades, weights=pesos_severidade)[0],
        "cliente_id": random.randint(1, 50000) if random.random() < 0.7 else None,
        "agencia_id": random.choice(agencia_ids),
        "correspondente_id": random.choice(correspondente_ids) if random.random() < 0.2 else None,
        "descricao": fake.sentence(nb_words=10),
        "data_evento": fake.date_between(start_date=date(2021, 1, 1), end_date=date(2024, 6, 30)),
        "hora_evento": fake.time(),
        "status": random.choice(status_auditoria),
        "responsavel_analise": fake.name() if random.random() < 0.6 else None,
    })

schema_auditoria = StructType([
    StructField("auditoria_id", IntegerType(), nullable=False),
    StructField("tipo_evento", StringType(), nullable=False),
    StructField("severidade", StringType(), nullable=False),
    StructField("cliente_id", IntegerType(), nullable=True),
    StructField("agencia_id", IntegerType(), nullable=False),
    StructField("correspondente_id", IntegerType(), nullable=True),
    StructField("descricao", StringType(), nullable=False),
    StructField("data_evento", DateType(), nullable=False),
    StructField("hora_evento", StringType(), nullable=False),
    StructField("status", StringType(), nullable=False),
    StructField("responsavel_analise", StringType(), nullable=True),
])

df_auditoria = spark.createDataFrame(auditoria_data, schema=schema_auditoria)
df_auditoria.write.mode("overwrite").saveAsTable(f"{target}.auditoria")
print(f"Registros de auditoria gerados: {df_auditoria.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Histórico de Clientes (para SCD Tipo 2)
# MAGIC
# MAGIC Simulação de mudanças no perfil do cliente ao longo do tempo.
# MAGIC Cada registro representa uma atualização no score, faixa de renda ou agência do cliente.
# MAGIC Este dado alimentará a dimensão `dim_cliente` com historização (SCD Tipo 2).

# COMMAND ----------

clientes_info = df_clientes.select(
    "cliente_id", "tipo_pessoa", "documento", "nome", "data_nascimento",
    "faixa_renda", "score_credito", "classificacao_pagador",
    "agencia_id", "data_cadastro", "uf_residencia"
).collect()

historico_data = []
record_id = 1

for cli in clientes_info:
    # ~20% dos clientes tiveram mudanças (entre 1 e 4 versões históricas)
    if random.random() < 0.20:
        n_mudancas = random.randint(1, 4)
        data_base = cli.data_cadastro
        score_atual = cli.score_credito
        faixa_atual = cli.faixa_renda
        agencia_atual = cli.agencia_id

        for j in range(n_mudancas):
            data_inicio = data_base + timedelta(days=90)
            if data_inicio >= date(2024, 6, 30):
                break
            data_mudanca = fake.date_between(
                start_date=data_inicio,
                end_date=date(2024, 6, 30)
            )

            # Simular mudanças realistas
            tipo_mudanca = random.choice(["score", "score", "faixa_renda", "agencia"])
            if tipo_mudanca == "score":
                variacao = random.randint(-150, 150)
                score_atual = int(np.clip(score_atual + variacao, 0, 1000))
            elif tipo_mudanca == "faixa_renda":
                faixa_atual = random.choice(faixas_renda)
            else:
                agencia_atual = random.choice(agencia_ids)

            classificacao_atual = "Bom Pagador" if score_atual >= 500 else "Mau Pagador"

            historico_data.append({
                "cliente_id": cli.cliente_id,
                "tipo_pessoa": cli.tipo_pessoa,
                "documento": cli.documento,
                "nome": cli.nome,
                "data_nascimento": cli.data_nascimento,
                "faixa_renda": faixa_atual,
                "score_credito": score_atual,
                "classificacao_pagador": classificacao_atual,
                "agencia_id": agencia_atual,
                "data_cadastro": cli.data_cadastro,
                "uf_residencia": cli.uf_residencia,
                "data_atualizacao": data_mudanca,
            })
            record_id += 1
            data_base = data_mudanca

# Adicionar também o estado "atual" de todos os clientes como registro mais recente
for cli in clientes_info:
    historico_data.append({
        "cliente_id": cli.cliente_id,
        "tipo_pessoa": cli.tipo_pessoa,
        "documento": cli.documento,
        "nome": cli.nome,
        "data_nascimento": cli.data_nascimento,
        "faixa_renda": cli.faixa_renda,
        "score_credito": cli.score_credito,
        "classificacao_pagador": cli.classificacao_pagador,
        "agencia_id": cli.agencia_id,
        "data_cadastro": cli.data_cadastro,
        "uf_residencia": cli.uf_residencia,
        "data_atualizacao": date(2024, 6, 30),
    })

schema_historico = StructType([
    StructField("cliente_id", IntegerType(), nullable=False),
    StructField("tipo_pessoa", StringType(), nullable=False),
    StructField("documento", StringType(), nullable=False),
    StructField("nome", StringType(), nullable=False),
    StructField("data_nascimento", DateType(), nullable=True),
    StructField("faixa_renda", StringType(), nullable=False),
    StructField("score_credito", IntegerType(), nullable=False),
    StructField("classificacao_pagador", StringType(), nullable=False),
    StructField("agencia_id", IntegerType(), nullable=False),
    StructField("data_cadastro", DateType(), nullable=False),
    StructField("uf_residencia", StringType(), nullable=False),
    StructField("data_atualizacao", DateType(), nullable=False),
])

df_historico = spark.createDataFrame(historico_data, schema=schema_historico)
df_historico.write.mode("overwrite").saveAsTable(f"{target}.clientes_historico")
print(f"Histórico de clientes gerado: {df_historico.count()} registros ({len(historico_data) - 50000} versões históricas)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumo da Geração

# COMMAND ----------

print("=" * 60)
print("RESUMO DA GERAÇÃO DE DADOS")
print("=" * 60)
tabelas = [
    "municipios", "agencias", "correspondentes", "clientes",
    "clientes_historico", "operacoes_credito", "cobrancas", "seguros",
    "transacoes_financeiras", "auditoria"
]
total = 0
for tabela in tabelas:
    count = spark.table(f"{target}.{tabela}").count()
    total += count
    print(f"  {tabela:<25} {count:>10,} registros")
print("-" * 60)
print(f"  {'TOTAL':<25} {total:>10,} registros")
print("=" * 60)

# COMMAND ----------

# MAGIC %md
# MAGIC **Dados gerados com sucesso.** Prossiga para: `03_pipeline/01_bronze`
