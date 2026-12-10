# Databricks notebook source
# MAGIC %md
# MAGIC # 03_gold · da Silver para as respostas
# MAGIC
# MAGIC | | |
# MAGIC |---|---|
# MAGIC | **Entra** | `clima.silver.clima_diario`, só `dq_ok = true` |
# MAGIC | **Sai** | `clima.gold.dias_extremos_por_mes` e `clima.gold.resumo_anual` |
# MAGIC | **Regra** | `CREATE OR REPLACE`: a Gold é pequena e derivada, então é recalculada inteira a cada execução |
# MAGIC
# MAGIC **A pergunta de negócio:** quais cidades tiveram mais dias de chuva forte e de calor extremo, mês a mês, e como
# MAGIC isso se compara entre os anos?
# MAGIC
# MAGIC **Limiares** (declarados, e não escondidos no SQL):
# MAGIC - **chuva forte:** `precipitacao_mm >= 30` num dia. Escolhido para separar o dia de temporal do dia chuvoso comum; revisar depois de ver a distribuição na Silver.
# MAGIC - **calor extremo:** `temp_max_c >= 35`.
# MAGIC - **dia com chuva:** `precipitacao_mm >= 1` (abaixo disso é garoa que o modelo espalha pela grade).

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS clima;
# MAGIC CREATE SCHEMA  IF NOT EXISTS clima.gold;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1 · Dias extremos por cidade e mês

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE clima.gold.dias_extremos_por_mes
# MAGIC COMMENT 'Dias de chuva forte (>= 30 mm) e calor extremo (máx >= 35 °C) por cidade e mês. Origem: clima.silver.clima_diario, dq_ok = true'
# MAGIC AS
# MAGIC SELECT cidade,
# MAGIC        CAST(date_trunc('MONTH', data) AS DATE)  AS mes,
# MAGIC        count(*)                                 AS dias,
# MAGIC        count_if(precipitacao_mm >= 1)           AS dias_com_chuva,
# MAGIC        count_if(precipitacao_mm >= 30)          AS dias_chuva_forte,
# MAGIC        count_if(temp_max_c >= 35)               AS dias_calor_extremo,
# MAGIC        round(sum(precipitacao_mm), 1)           AS precipitacao_mm,
# MAGIC        max(precipitacao_mm)                     AS maior_chuva_dia_mm,
# MAGIC        round(avg(temp_max_c), 1)                AS temp_max_media_c,
# MAGIC        max(temp_max_c)                          AS temp_max_absoluta_c
# MAGIC FROM clima.silver.clima_diario
# MAGIC WHERE dq_ok
# MAGIC GROUP BY ALL;
# MAGIC
# MAGIC ALTER TABLE clima.gold.dias_extremos_por_mes ALTER COLUMN cidade COMMENT 'Slug da cidade';
# MAGIC ALTER TABLE clima.gold.dias_extremos_por_mes ALTER COLUMN mes COMMENT 'Primeiro dia do mês, no fuso da cidade';
# MAGIC ALTER TABLE clima.gold.dias_extremos_por_mes ALTER COLUMN dias COMMENT 'Dias com dq_ok no mês. Soma por cidade = linhas dq_ok da Silver';
# MAGIC ALTER TABLE clima.gold.dias_extremos_por_mes ALTER COLUMN dias_com_chuva COMMENT 'Dias com precipitação >= 1 mm';
# MAGIC ALTER TABLE clima.gold.dias_extremos_por_mes ALTER COLUMN dias_chuva_forte COMMENT 'Dias com precipitação >= 30 mm';
# MAGIC ALTER TABLE clima.gold.dias_extremos_por_mes ALTER COLUMN dias_calor_extremo COMMENT 'Dias com máxima >= 35 °C';
# MAGIC ALTER TABLE clima.gold.dias_extremos_por_mes ALTER COLUMN precipitacao_mm COMMENT 'Chuva total do mês, em mm';
# MAGIC ALTER TABLE clima.gold.dias_extremos_por_mes ALTER COLUMN maior_chuva_dia_mm COMMENT 'Maior precipitação num único dia do mês, em mm';
# MAGIC ALTER TABLE clima.gold.dias_extremos_por_mes ALTER COLUMN temp_max_media_c COMMENT 'Média das máximas diárias, em °C';
# MAGIC ALTER TABLE clima.gold.dias_extremos_por_mes ALTER COLUMN temp_max_absoluta_c COMMENT 'Maior máxima do mês, em °C';
# MAGIC
# MAGIC SELECT * FROM clima.gold.dias_extremos_por_mes ORDER BY cidade, mes;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 · Resumo anual por cidade

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE clima.gold.resumo_anual
# MAGIC COMMENT 'Resumo climático anual por cidade. Origem: clima.silver.clima_diario, dq_ok = true'
# MAGIC AS
# MAGIC SELECT cidade,
# MAGIC        year(data)                                    AS ano,
# MAGIC        count(*)                                      AS dias,
# MAGIC        round(sum(precipitacao_mm), 1)                AS precipitacao_mm,
# MAGIC        count_if(precipitacao_mm >= 1)                AS dias_com_chuva,
# MAGIC        count_if(precipitacao_mm >= 30)               AS dias_chuva_forte,
# MAGIC        count_if(temp_max_c >= 35)                    AS dias_calor_extremo,
# MAGIC        round(avg((temp_max_c + temp_min_c) / 2), 1)  AS temp_media_c,
# MAGIC        max(temp_max_c)                               AS temp_max_absoluta_c,
# MAGIC        min(temp_min_c)                               AS temp_min_absoluta_c,
# MAGIC        max(precipitacao_mm)                          AS maior_chuva_dia_mm
# MAGIC FROM clima.silver.clima_diario
# MAGIC WHERE dq_ok
# MAGIC GROUP BY ALL;
# MAGIC
# MAGIC ALTER TABLE clima.gold.resumo_anual ALTER COLUMN cidade COMMENT 'Slug da cidade';
# MAGIC ALTER TABLE clima.gold.resumo_anual ALTER COLUMN ano COMMENT 'Ano, no fuso da cidade';
# MAGIC ALTER TABLE clima.gold.resumo_anual ALTER COLUMN dias COMMENT 'Dias com dq_ok no ano. Soma por cidade = linhas dq_ok da Silver';
# MAGIC ALTER TABLE clima.gold.resumo_anual ALTER COLUMN precipitacao_mm COMMENT 'Chuva total do ano, em mm';
# MAGIC ALTER TABLE clima.gold.resumo_anual ALTER COLUMN dias_com_chuva COMMENT 'Dias com precipitação >= 1 mm';
# MAGIC ALTER TABLE clima.gold.resumo_anual ALTER COLUMN dias_chuva_forte COMMENT 'Dias com precipitação >= 30 mm';
# MAGIC ALTER TABLE clima.gold.resumo_anual ALTER COLUMN dias_calor_extremo COMMENT 'Dias com máxima >= 35 °C';
# MAGIC ALTER TABLE clima.gold.resumo_anual ALTER COLUMN temp_media_c COMMENT 'Média de (máxima + mínima) / 2, em °C';
# MAGIC ALTER TABLE clima.gold.resumo_anual ALTER COLUMN temp_max_absoluta_c COMMENT 'Maior máxima do ano, em °C';
# MAGIC ALTER TABLE clima.gold.resumo_anual ALTER COLUMN temp_min_absoluta_c COMMENT 'Menor mínima do ano, em °C';
# MAGIC ALTER TABLE clima.gold.resumo_anual ALTER COLUMN maior_chuva_dia_mm COMMENT 'Maior precipitação num único dia, em mm';
# MAGIC
# MAGIC SELECT * FROM clima.gold.resumo_anual ORDER BY cidade, ano;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3 · A resposta: ranking de dias extremos no período

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT cidade,
# MAGIC        sum(dias_chuva_forte)   AS dias_chuva_forte,
# MAGIC        sum(dias_calor_extremo) AS dias_calor_extremo,
# MAGIC        round(avg(precipitacao_mm), 0) AS chuva_media_anual_mm
# MAGIC FROM clima.gold.resumo_anual
# MAGIC GROUP BY cidade
# MAGIC ORDER BY dias_chuva_forte DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4 · Conferência: Gold contra Silver
# MAGIC Por cidade, a soma de `dias` em cada Gold tem que ser igual às linhas `dq_ok` da Silver. Se um filtro ou
# MAGIC agrupamento perder linha no caminho, a soma denuncia, e o Job falha.

# COMMAND ----------

conf = spark.sql("""
    SELECT cidade, s.silver_dq_ok, m.gold_mes, a.gold_ano,
           s.silver_dq_ok = m.gold_mes AND s.silver_dq_ok = a.gold_ano AS bate
    FROM      (SELECT cidade, count(*) AS silver_dq_ok FROM clima.silver.clima_diario WHERE dq_ok GROUP BY cidade) s
    FULL JOIN (SELECT cidade, sum(dias) AS gold_mes FROM clima.gold.dias_extremos_por_mes GROUP BY cidade) m USING (cidade)
    FULL JOIN (SELECT cidade, sum(dias) AS gold_ano FROM clima.gold.resumo_anual GROUP BY cidade) a USING (cidade)
    ORDER BY cidade
""")
display(conf)

if conf.where("bate IS NOT TRUE").count() > 0:
    raise Exception("Gold não bate com a Silver")
