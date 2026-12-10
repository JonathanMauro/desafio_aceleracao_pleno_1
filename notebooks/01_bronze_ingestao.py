# Databricks notebook source
# MAGIC %md
# MAGIC # 01_bronze_ingestao · clima diário, de qualquer cidade, da API até a Bronze
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Parâmetros** | `cidade` (da task) · `ano_inicio`, `ano_fim`, `extrair` (do Job) |
# MAGIC | **Entra** | Open-Meteo Historical Weather API (`/v1/archive`), uma chamada por cidade e ano |
# MAGIC | **Sai** | `landing/clima_diario/<cidade>/ano=AAAA/extraido_em=AAAA-MM-DD.json` e `clima.bronze.clima_diario_<cidade>` |
# MAGIC | **Memória** | `checkpoints/clima_diario/<cidade>`: um checkpoint por cidade |
# MAGIC | **Regra** | rodar de novo no mesmo dia sobrescreve os mesmos arquivos e a Bronze recebe **0 linhas novas** |
# MAGIC
# MAGIC Decisões deste notebook:
# MAGIC 1. **Landing antes da tabela.** A resposta vai para o volume byte a byte, como veio.
# MAGIC 2. **Fatia = cidade.** É o parâmetro da task. Landing, checkpoint e tabela saem dele (`cidades.caminhos`).
# MAGIC 3. **Um arquivo por ano e por dia de extração.** A Open-Meteo não informa quando um dado foi revisado. A data
# MAGIC    da extração, no nome do arquivo, é a **versão** que a Silver usa no `MERGE`. Extrair de novo em outro dia gera
# MAGIC    um arquivo novo (uma versão nova). No mesmo dia, sobrescreve o mesmo arquivo.
# MAGIC 4. **Só anos fechados.** O dado recente ainda é revisado: o ERA5 chega com ~5 dias de atraso e o modo padrão da
# MAGIC    API troca a previsão (IFS) pela reanálise quando ela sai. Pedir o ano corrente é erro de parâmetro.
# MAGIC 5. **Conferência antes de gravar.** A API não tem `/count`: o esperado é o número de dias do ano, e cada
# MAGIC    variável tem que vir com esse mesmo tamanho.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS clima;
# MAGIC CREATE SCHEMA  IF NOT EXISTS clima.bronze;
# MAGIC CREATE SCHEMA  IF NOT EXISTS clima.silver;
# MAGIC CREATE SCHEMA  IF NOT EXISTS clima.gold;
# MAGIC CREATE VOLUME  IF NOT EXISTS clima.bronze.landing;
# MAGIC CREATE VOLUME  IF NOT EXISTS clima.bronze.checkpoints;

# COMMAND ----------

import datetime as dt
import json
import os
import time

import requests
from pyspark.sql import functions as F

from cidades import API, CIDADES, VARIAVEIS_DIARIAS, caminhos

dbutils.widgets.dropdown("cidade", "juiz_de_fora", list(CIDADES))
dbutils.widgets.text("ano_inicio", "2023")
dbutils.widgets.text("ano_fim", "2025")
dbutils.widgets.dropdown("extrair", "sim", ["sim", "nao"])

CIDADE     = dbutils.widgets.get("cidade")
ANO_INICIO = int(dbutils.widgets.get("ano_inicio"))
ANO_FIM    = int(dbutils.widgets.get("ano_fim"))
EXTRAIR    = dbutils.widgets.get("extrair") == "sim"

cfg   = CIDADES[CIDADE]
paths = caminhos(CIDADE)
LANDING, CKPT, TABELA = paths["landing"], paths["ckpt"], paths["tabela"]
HOJE  = dt.date.today()

if ANO_FIM >= HOJE.year:
    raise ValueError(f"ano_fim={ANO_FIM}: só anos fechados (até {HOJE.year - 1}). O dado recente ainda é revisado.")
if ANO_INICIO > ANO_FIM:
    raise ValueError(f"ano_inicio={ANO_INICIO} > ano_fim={ANO_FIM}")

print(f"cidade={CIDADE} ({cfg['nome']}/{cfg['uf']})  anos={ANO_INICIO}..{ANO_FIM}  extrair={EXTRAIR}")
print(f"  -> {LANDING}\n  -> {TABELA}\n  ckpt {CKPT}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Extração: API → landing
# MAGIC | Resposta | O que fazer |
# MAGIC |---|---|
# MAGIC | `200` | conferir e gravar |
# MAGIC | `429` ou `5xx` | esperar (1, 2, 4, 8, 16 s) e tentar de novo |
# MAGIC | `400` e outros `4xx` | falhar na hora: o pedido está errado (a API explica no campo `reason`) |

# COMMAND ----------

def chamar(params, tentativas=5):
    for i in range(tentativas):
        r = requests.get(API, params=params, timeout=120)
        if r.status_code == 429 or r.status_code >= 500:
            print(f"  {r.status_code}, nova tentativa em {2 ** i}s")
            time.sleep(2 ** i)
            continue
        if r.status_code >= 400:
            raise ValueError(f"{r.status_code}: {r.text[:300]}")
        return r
    r.raise_for_status()


def dias_no_ano(ano):
    return (dt.date(ano + 1, 1, 1) - dt.date(ano, 1, 1)).days


def extrair_ano(ano):
    params = {
        "latitude":   cfg["lat"],
        "longitude":  cfg["lon"],
        "start_date": f"{ano}-01-01",
        "end_date":   f"{ano}-12-31",
        "daily":      ",".join(VARIAVEIS_DIARIAS),
        "timezone":   cfg["fuso"],
    }
    resposta = chamar(params)
    corpo    = resposta.json()

    esperado = dias_no_ano(ano)
    daily    = corpo["daily"]
    tamanhos = {v: len(daily.get(v) or []) for v in ["time", *VARIAVEIS_DIARIAS]}
    if set(tamanhos.values()) != {esperado}:
        raise ValueError(f"{ano}: esperado {esperado} dias em todas as variáveis, veio {tamanhos}")
    if daily["time"][0] != f"{ano}-01-01" or daily["time"][-1] != f"{ano}-12-31":
        raise ValueError(f"{ano}: janela errada {daily['time'][0]}..{daily['time'][-1]}")

    destino = f"{LANDING}/ano={ano}/extraido_em={HOJE.isoformat()}.json"
    os.makedirs(os.path.dirname(destino), exist_ok=True)
    with open(destino, "wb") as f:
        f.write(resposta.content)          # byte a byte, como veio
    return esperado


if EXTRAIR:
    falhas, total = [], 0
    for ano in range(ANO_INICIO, ANO_FIM + 1):
        try:
            n = extrair_ano(ano)
            total += n
            print(f"✓ {ano}  {n} dias")
        except Exception as erro:
            falhas.append((ano, str(erro)))
            print(f"✗ {ano}  {erro}")
        time.sleep(1)                      # API pública: uma pausa entre chamadas
    print(f"total {total} dias")
    if falhas:
        raise Exception(f"{len(falhas)} ano(s) falharam: {falhas}")
else:
    print("extrair=nao: usando o que já está na landing")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Conferência da landing
# MAGIC Esperado: um arquivo por ano em cada dia de extração.

# COMMAND ----------

for pasta in sorted(dbutils.fs.ls(LANDING + "/"), key=lambda p: p.name):
    for a in dbutils.fs.ls(pasta.path):
        print(f"{pasta.name}{a.name:<32} {a.size / 1e3:>6.1f} KB")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Carga: landing → Bronze (Auto Loader)
# MAGIC Uma linha da Bronze = uma resposta da API (uma cidade, um ano, uma extração). O Auto Loader lembra, pelo
# MAGIC checkpoint, quais arquivos já leu: rodar de novo sem arquivo novo grava **0 linhas**.
# MAGIC
# MAGIC O checkpoint é **um por cidade**, derivado do mesmo caminho da landing. Duas cidades no mesmo checkpoint
# MAGIC misturariam a memória das duas consultas (o `LOCATION_OVERLAP` do desafio 2).

# COMMAND ----------

antes = spark.table(TABELA).count() if spark.catalog.tableExists(TABELA) else 0

(
    spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("multiLine", "true")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation", f"{CKPT}/_schema")
        .option("cloudFiles.partitionColumns", "ano")
        .load(LANDING + "/")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    .writeStream
        .option("checkpointLocation", CKPT)
        .trigger(availableNow=True)
        .toTable(TABELA)
).awaitTermination()

depois = spark.table(TABELA).count()
print(f"{TABELA}\n  nesta execução: {depois - antes} linhas\n  total:          {depois} linhas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Conferências
# MAGIC Cada linha da Bronze tem que ter o número de dias do seu ano em `daily.time`.

# COMMAND ----------

display(spark.sql(f"""
    SELECT CAST(ano AS INT) AS ano,
           regexp_extract(_source_file, 'extraido_em=([0-9-]+)', 1)  AS extraido_em,
           size(daily.time)                                          AS dias_na_bronze,
           datediff(make_date(CAST(ano AS INT) + 1, 1, 1), make_date(CAST(ano AS INT), 1, 1))  AS dias_no_ano,
           size(daily.time) = datediff(make_date(CAST(ano AS INT) + 1, 1, 1), make_date(CAST(ano AS INT), 1, 1)) AS bate
    FROM {TABELA}
    ORDER BY ano, extraido_em
"""))

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {TABELA}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numOutputRows"].alias("linhas_gravadas")))
