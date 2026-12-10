# Databricks notebook source
# MAGIC %md
# MAGIC # 02_silver · das Bronzes de cada cidade para um contrato só
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Entra** | `clima.bronze.clima_diario_<cidade>` · 1 linha = 1 resposta da API (cidade, ano, extração) |
# MAGIC | **Sai** | `clima.silver.clima_diario` · **1 linha = 1 cidade em 1 dia (no fuso da cidade)**, na extração mais nova |
# MAGIC | **Chave** | `(cidade, data)` |
# MAGIC | **Versão** | `extraido_em`, a data da extração, tirada do nome do arquivo na landing |
# MAGIC | **Regra** | rodar de novo não insere nem atualiza nada: o 2º `MERGE` mexe em **0 linhas** |
# MAGIC
# MAGIC As promessas da Silver:
# MAGIC 1. **Grão.** Os arrays de `daily` viram linhas: uma por cidade e dia.
# MAGIC 2. **Tipo.** Nomes em português, `DATE` para a data, `DOUBLE`/`INT` para as medidas, unidades no `COMMENT`.
# MAGIC 3. **Escopo.** Anos fechados e completos (a Bronze já recusa o ano corrente). Todas as cidades de `CIDADES`.
# MAGIC 4. **Versão.** `MERGE` por `(cidade, data)`: dia novo entra; extração mais nova atualiza; a mesma, ou mais velha, não mexe.
# MAGIC 5. **Qualidade.** Regras escritas a partir do dado, cada uma com a contagem de violações e a ação decidida.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS clima;
# MAGIC CREATE SCHEMA  IF NOT EXISTS clima.silver;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS clima.silver.clima_diario (
# MAGIC   cidade                STRING  NOT NULL COMMENT 'Slug da cidade (juiz_de_fora, manaus...). Definido em notebooks/cidades.py',
# MAGIC   data                  DATE    NOT NULL COMMENT 'Dia no fuso local da cidade (coluna fuso)',
# MAGIC   temp_max_c            DOUBLE  COMMENT 'Temperatura máxima do ar a 2 m, em °C',
# MAGIC   temp_min_c            DOUBLE  COMMENT 'Temperatura mínima do ar a 2 m, em °C',
# MAGIC   sensacao_max_c        DOUBLE  COMMENT 'Sensação térmica máxima, em °C',
# MAGIC   precipitacao_mm       DOUBLE  COMMENT 'Precipitação total do dia (chuva + neve), em mm',
# MAGIC   chuva_mm              DOUBLE  COMMENT 'Só chuva, em mm',
# MAGIC   horas_precipitacao    DOUBLE  COMMENT 'Horas do dia com precipitação',
# MAGIC   vento_max_kmh         DOUBLE  COMMENT 'Velocidade máxima do vento a 10 m, em km/h',
# MAGIC   rajada_max_kmh        DOUBLE  COMMENT 'Rajada máxima a 10 m, em km/h',
# MAGIC   codigo_tempo          INT     COMMENT 'Código WMO do tempo mais severo do dia',
# MAGIC   latitude              DOUBLE  COMMENT 'Latitude da célula do modelo usada pela API (não é a pedida)',
# MAGIC   longitude             DOUBLE  COMMENT 'Longitude da célula do modelo usada pela API (não é a pedida)',
# MAGIC   elevacao_m            DOUBLE  COMMENT 'Elevação usada pela API, em metros',
# MAGIC   fuso                  STRING  COMMENT 'Fuso IANA que define o dia (America/Sao_Paulo, America/Manaus)',
# MAGIC   extraido_em           DATE    NOT NULL COMMENT 'Dia em que a resposta foi baixada. É a versão que decide o MERGE',
# MAGIC   dq_problemas          ARRAY<STRING> COMMENT 'Regras de qualidade que a linha viola. Vazio = linha boa',
# MAGIC   dq_ok                 BOOLEAN COMMENT 'true se dq_problemas está vazio. A Gold só usa linhas com dq_ok',
# MAGIC   _arquivo_origem       STRING  COMMENT 'Arquivo da landing de onde a versão atual veio',
# MAGIC   _atualizado_na_silver TIMESTAMP COMMENT 'Quando o MERGE gravou esta versão',
# MAGIC   CONSTRAINT clima_diario_pk PRIMARY KEY (cidade, data)
# MAGIC )
# MAGIC COMMENT 'Clima diário por cidade (Open-Meteo, Historical Weather API), um dia por linha, na extração mais nova. Anos fechados'
# MAGIC TBLPROPERTIES (delta.enableChangeDataFeed = true);

# COMMAND ----------

# MAGIC %run ./cidades

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window


SILVER  = "clima.silver.clima_diario"
COLUNAS = spark.table(SILVER).columns          # o contrato, lido da própria tabela

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Grão: uma linha por cidade e dia
# MAGIC Na Bronze, cada linha é um ano inteiro, com `daily` guardando **um array por variável**, todos do mesmo
# MAGIC tamanho. O `posexplode` em `daily.time` dá a posição `i` de cada dia, e a mesma posição pega o valor de cada
# MAGIC variável (`daily.temperature_2m_max[i]`).

# COMMAND ----------

bronzes = []
for cidade in CIDADES:
    tabela = caminhos(cidade)["tabela"]
    if spark.catalog.tableExists(tabela):
        bronzes.append(spark.table(tabela).withColumn("cidade", F.lit(cidade)))
    else:
        print(f"⚠ {tabela} não existe ainda: a Bronze dessa cidade não rodou")

if not bronzes:
    raise Exception("Nenhuma Bronze encontrada")

bronze = bronzes[0]
for b in bronzes[1:]:
    bronze = bronze.unionByName(b, allowMissingColumns=True)

explodido = bronze.select(
    "cidade", "latitude", "longitude", "elevation", "timezone", "daily", "_source_file",
    F.posexplode("daily.time").alias("i", "dia"),
)

print(f"Bronze:    {bronze.count():>6} linhas (respostas da API)")
print(f"explodido: {explodido.count():>6,} linhas (dias, todas as extrações)".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Tipo: nomes, tipos e unidades do contrato
# MAGIC | Silver | API (`daily.*`) | Decisão |
# MAGIC |---|---|---|
# MAGIC | `data` | `time` (`"2024-01-31"`) | texto → `DATE`. Já é o dia local, porque o pedido manda `timezone` |
# MAGIC | `temp_max_c`, `temp_min_c` | `temperature_2m_max`, `_min` | °C, `DOUBLE` |
# MAGIC | `precipitacao_mm`, `chuva_mm` | `precipitation_sum`, `rain_sum` | mm, `DOUBLE` |
# MAGIC | `codigo_tempo` | `weather_code` | código WMO, `INT` |
# MAGIC | `latitude`, `longitude` | topo da resposta | a célula da grade do modelo, que difere um pouco da coordenada pedida |
# MAGIC | `extraido_em` | nome do arquivo | `extraido_em=AAAA-MM-DD.json` → `DATE` |

# COMMAND ----------

def v(nome):
    return F.expr(f"daily.{nome}[i]")

dias = explodido.select(
    "cidade",
    F.to_date("dia").alias("data"),
    v("temperature_2m_max").cast("double").alias("temp_max_c"),
    v("temperature_2m_min").cast("double").alias("temp_min_c"),
    v("apparent_temperature_max").cast("double").alias("sensacao_max_c"),
    v("precipitation_sum").cast("double").alias("precipitacao_mm"),
    v("rain_sum").cast("double").alias("chuva_mm"),
    v("precipitation_hours").cast("double").alias("horas_precipitacao"),
    v("wind_speed_10m_max").cast("double").alias("vento_max_kmh"),
    v("wind_gusts_10m_max").cast("double").alias("rajada_max_kmh"),
    v("weather_code").cast("int").alias("codigo_tempo"),
    F.col("latitude").cast("double").alias("latitude"),
    F.col("longitude").cast("double").alias("longitude"),
    F.col("elevation").cast("double").alias("elevacao_m"),
    F.col("timezone").alias("fuso"),
    F.to_date(F.regexp_extract("_source_file", r"extraido_em=([0-9-]+)", 1)).alias("extraido_em"),
    F.col("_source_file").alias("_arquivo_origem"),
)

display(dias.where("cidade = 'juiz_de_fora'").orderBy("data").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · Versão: uma linha por `(cidade, data)` antes do MERGE
# MAGIC O mesmo dia aparece uma vez por extração. O `MERGE` exige no máximo uma linha de origem por chave, então
# MAGIC fica a de `extraido_em` mais nova.

# COMMAND ----------

mais_nova = (Window.partitionBy("cidade", "data")
                   .orderBy(F.col("extraido_em").desc(), F.col("_arquivo_origem").desc()))

origem = (dias.withColumn("_ordem", F.row_number().over(mais_nova))
              .where("_ordem = 1").drop("_ordem"))

print(f"antes:  {dias.count():>6,} linhas".replace(",", "."))
print(f"depois: {origem.count():>6,} linhas, uma por (cidade, data)".replace(",", "."))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Olhar o dado antes de escrever regra
# MAGIC Mínimo, máximo e nulos de cada medida, por cidade. As faixas das regras abaixo vêm daqui, e não do palpite.

# COMMAND ----------

display(origem.groupBy("cidade").agg(
    F.count("*").alias("dias"),
    F.min("data").alias("primeiro_dia"), F.max("data").alias("ultimo_dia"),
    F.min("temp_min_c").alias("temp_min"), F.max("temp_max_c").alias("temp_max"),
    F.min("precipitacao_mm").alias("precip_min"), F.max("precipitacao_mm").alias("precip_max"),
    F.max("rajada_max_kmh").alias("rajada_max"),
    F.count_if(F.col("temp_max_c").isNull() | F.col("temp_min_c").isNull()
               | F.col("precipitacao_mm").isNull()).alias("dias_com_nulo"),
    F.count_if(F.col("temp_max_c") < F.col("temp_min_c")).alias("max_menor_que_min"),
).orderBy("cidade"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5 · Data quality
# MAGIC | # | Regra | Por quê | Ação |
# MAGIC |---|---|---|---|
# MAGIC | R1 | chave `(cidade, data)` sem nulo e sem repetição | é a chave do `MERGE`; repetida, o `MERGE` falha ou grava o dia errado | **falha o Job** |
# MAGIC | R2 | cada `(cidade, ano)` tem todos os dias do ano | escopo = anos completos; ano pela metade distorce soma de chuva e contagem de dias | **falha o Job** |
# MAGIC | R3 | `data` não está no futuro nem depois de `extraido_em` | dado de um dia que ainda não aconteceu é previsão, e não histórico | **falha o Job** |
# MAGIC | R4 | temperatura, precipitação e chuva não nulas | a Gold soma e conta esses campos; nulo some da soma em silêncio | **marca** (`sem_medicao`) |
# MAGIC | R5 | `temp_max_c >= temp_min_c` | fisicamente impossível ao contrário | **marca** (`max_menor_que_min`) |
# MAGIC | R6 | temperaturas entre −10 °C e 46 °C | fora dos recordes já medidos no Brasil (≈ −14 °C e ≈ 45 °C), com folga para a grade do modelo | **marca** (`temperatura_implausivel`) |
# MAGIC | R7 | `precipitacao_mm` entre 0 e 400 | chuva negativa não existe; acima de ~400 mm/dia seria recorde nacional | **marca** (`precipitacao_implausivel`) |
# MAGIC
# MAGIC **Por que marcar, e não apagar:** a linha marcada continua na Silver, à vista, com o motivo em `dq_problemas`.
# MAGIC Quem decide o que fazer com ela é a Gold, que usa só `dq_ok = true`. As regras R1–R3 falham o Job porque
# MAGIC indicam erro no pipeline (extração ou escopo), e não um dia estranho.

# COMMAND ----------

regras_marca = {
    "sem_medicao": (F.col("temp_max_c").isNull() | F.col("temp_min_c").isNull()
                    | F.col("precipitacao_mm").isNull() | F.col("chuva_mm").isNull()),
    "max_menor_que_min": F.col("temp_max_c") < F.col("temp_min_c"),
    "temperatura_implausivel": (~F.col("temp_max_c").between(-10, 46)
                                | ~F.col("temp_min_c").between(-10, 46)),
    "precipitacao_implausivel": ~F.col("precipitacao_mm").between(0, 400),
}

marcado = origem.withColumn(
    "dq_problemas",
    F.filter(F.array(*[F.when(cond, F.lit(nome)) for nome, cond in regras_marca.items()]),
             lambda x: x.isNotNull()),
).withColumn("dq_ok", F.size("dq_problemas") == 0)

# R1: chave
r1_nulos = marcado.where("cidade IS NULL OR data IS NULL").count()
r1_dup   = marcado.groupBy("cidade", "data").count().where("count > 1").count()

# R2: completude por cidade e ano
por_ano = (marcado.groupBy("cidade", F.year("data").alias("ano"))
                  .agg(F.count("*").alias("dias"))
                  .withColumn("esperado", F.datediff(F.make_date(F.col("ano") + 1, F.lit(1), F.lit(1)),
                                                     F.make_date(F.col("ano"), F.lit(1), F.lit(1)))))
r2_incompletos = por_ano.where("dias <> esperado").count()

# R3: futuro
r3_futuro = marcado.where("data > current_date() OR data > extraido_em").count()

relatorio = [
    ("R1 chave nula",             r1_nulos,       "falha o Job"),
    ("R1 chave repetida",         r1_dup,         "falha o Job"),
    ("R2 (cidade, ano) incompleto", r2_incompletos, "falha o Job"),
    ("R3 data no futuro",         r3_futuro,      "falha o Job"),
] + [
    (f"marca: {nome}", marcado.where(F.array_contains("dq_problemas", nome)).count(), "marca, fica fora da Gold")
    for nome in regras_marca
]

total = marcado.count()
print(f"{'regra':<38}{'violações':>10}   ação")
for regra, n, acao in relatorio:
    print(f"{regra:<38}{n:>10}   {acao}")
print(f"\nlinhas: {total:,} · dq_ok: {marcado.where('dq_ok').count():,}".replace(",", "."))

display(por_ano.orderBy("cidade", "ano"))

bloqueantes = [(r, n) for r, n, acao in relatorio if acao == "falha o Job" and n > 0]
if bloqueantes:
    raise Exception(f"Data quality bloqueante: {bloqueantes}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6 · MERGE
# MAGIC | A origem traz | A Silver tem | Resultado |
# MAGIC |---|---|---|
# MAGIC | `(cidade, data)` novo | nada | **INSERT** |
# MAGIC | `(cidade, data)` de uma extração mais nova | a versão anterior | **UPDATE** |
# MAGIC | `(cidade, data)` da mesma extração, ou mais velha | a mesma chave | nada |

# COMMAND ----------

def merge_clima(df):
    (df.withColumn("_atualizado_na_silver", F.current_timestamp())
       .select(*COLUNAS)
       .createOrReplaceTempView("origem"))
    return spark.sql(f"""
        MERGE INTO {SILVER} AS t
        USING origem AS s
        ON t.cidade = s.cidade AND t.data = s.data
        WHEN MATCHED AND s.extraido_em > t.extraido_em THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

primeiro = merge_clima(marcado)
display(primeiro)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Prova de idempotência
# MAGIC O mesmo `MERGE`, com a mesma origem, de novo. Esperado: `num_affected_rows = 0`.

# COMMAND ----------

segundo = merge_clima(marcado).first()
print(f"2º MERGE: afetadas={segundo.num_affected_rows} · atualizadas={segundo.num_updated_rows} · inseridas={segundo.num_inserted_rows}")
if segundo.num_affected_rows != 0:
    raise Exception("O 2º MERGE mexeu em linhas: a condição de versão não está segurando")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7 · Conferências: Silver contra Bronze
# MAGIC Por cidade, as linhas da Silver têm que ser iguais aos `(cidade, data)` distintos da Bronze explodida.

# COMMAND ----------

bronze_dias = dias.groupBy("cidade").agg(F.countDistinct("data").alias("dias_distintos_bronze"))
silver_dias = spark.table(SILVER).groupBy("cidade").agg(
    F.count("*").alias("linhas_silver"), F.count_if("dq_ok").alias("dq_ok"))

display(bronze_dias.join(silver_dias, "cidade", "full")
        .withColumn("bate", F.col("dias_distintos_bronze") == F.col("linhas_silver"))
        .orderBy("cidade"))

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {SILVER}")
        .select("version", "timestamp", "operation",
                F.col("operationMetrics")["numTargetRowsInserted"].alias("inseridas"),
                F.col("operationMetrics")["numTargetRowsUpdated"].alias("atualizadas"))
        .limit(5))
