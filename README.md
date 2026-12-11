# Lakehouse Clima

Projeto final da trilha **Engenheiro de Dados Pleno** (Lakehouse Sísmico, Empregadados): uma API pública levada até
a camada Gold no **Databricks Free Edition**, com arquitetura medalhão, conferências em cada camada, idempotência,
data quality, um Job descrito em `databricks.yml` e tudo versionado aqui.

## A API

[Open-Meteo, Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api), endpoint
`https://archive-api.open-meteo.com/v1/archive`. Sem chave (uso não comercial), resposta em JSON, dados diários de
reanálise (ERA5 / ERA5-Land, combinados pelo modo padrão *Best Match*).

## A pergunta de negócio

**Quais cidades tiveram mais dias de chuva forte e de calor extremo, mês a mês, de 2023 a 2025?**

Cidades: Juiz de Fora (MG), Rio de Janeiro (RJ), Belo Horizonte (MG), Manaus (AM) e Porto Alegre (RS).

## Desenho das camadas

```
API Open-Meteo ──► landing (volume) ──► bronze ──► silver ──► gold
 1 chamada por      clima_diario/<cidade>/   1 tabela     1 tabela,    2 tabelas
 cidade e ano       ano=AAAA/                por cidade   todas as     agregadas
                    extraido_em=AAAA-MM-DD   (Auto        cidades
                    .json                    Loader)      (MERGE + DQ)
```

| Camada | Objeto | Grão |
|---|---|---|
| landing | `/Volumes/clima/bronze/landing/clima_diario/<cidade>/ano=AAAA/extraido_em=AAAA-MM-DD.json` | 1 arquivo = 1 resposta da API (cidade, ano, dia da extração) |
| bronze | `clima.bronze.clima_diario_<cidade>` | 1 linha = 1 resposta da API, como veio |
| silver | `clima.silver.clima_diario` | 1 linha = 1 cidade em 1 dia (fuso da cidade), na extração mais nova |
| gold | `clima.gold.dias_extremos_por_mes` | 1 linha = 1 cidade em 1 mês |
| gold | `clima.gold.resumo_anual` | 1 linha = 1 cidade em 1 ano |

| Notebook | O que faz |
|---|---|
| `notebooks/cidades.py` | Configuração: catálogo, cidades (coordenadas e fuso), variáveis pedidas e caminhos derivados da cidade |
| `notebooks/01_bronze_ingestao.py` | Extração para a landing, conferida, e carga na Bronze com Auto Loader. Parâmetro `cidade` |
| `notebooks/02_silver.py` | Grão, tipos, versão, data quality e `MERGE` na Silver, com conferência contra a Bronze |
| `notebooks/03_gold.py` | As duas tabelas Gold e a conferência contra a Silver |

## Decisões

- **Fatia (parâmetro da Bronze): `cidade`.** Landing, checkpoint e tabela saem dela, em `cidades.caminhos()`.
  Nova cidade = nova entrada em `CIDADES`, mais uma task no `databricks.yml`.
- **Grão da Silver:** um dia por cidade, no fuso local (`America/Sao_Paulo`, e `America/Manaus` para Manaus),
  porque é isso que "um dia de chuva" significa para quem mora lá.
- **Chave:** `(cidade, data)`.
- **Versão:** a API não tem campo de última atualização. O critério escolhido é a **data da extração**
  (`extraido_em`), gravada no nome do arquivo da landing. Uma extração mais nova substitui a anterior no `MERGE`;
  a mesma, ou uma mais velha, não mexe em nada. Motivo: os dados recentes são revisados (o ERA5 chega com ~5 dias de
  atraso e substitui a estimativa inicial), e a extração mais recente é a melhor visão disponível.
- **Escopo:** anos fechados e completos, 2023 a 2025. A Bronze recusa o ano corrente. Contagem esperada: 1.096 dias
  por cidade (2023: 365, 2024: 366, 2025: 365), **5.480 linhas** na Silver.
- **Limiares da Gold:** chuva forte = precipitação ≥ 30 mm/dia; calor extremo = máxima ≥ 35 °C; dia com chuva =
  precipitação ≥ 1 mm.

## Data quality (Silver)

Antes das regras, o perfil do dado (2023–2025, 5 cidades): mínima mais baixa **2,4 °C** (Porto Alegre), máxima mais
alta **40,0 °C** (Rio de Janeiro), maior chuva num dia **136,9 mm** (Rio de Janeiro), nenhum nulo, nenhum dia com
máxima menor que a mínima. As faixas de R6 e R7 ficam bem acima disso, perto dos recordes já medidos no Brasil: a
regra pega erro de dado, e não um dia extremo de verdade (que é exatamente o que a Gold quer contar).

| # | Regra | Violações | Ação |
|---|---|---:|---|
| R1 | chave `(cidade, data)` sem nulo e sem repetição | 0 | falha o Job |
| R2 | cada `(cidade, ano)` com todos os dias do ano | 0 | falha o Job |
| R3 | `data` não está no futuro nem depois de `extraido_em` | 0 | falha o Job |
| R4 | temperatura e precipitação não nulas | 0 | marca (`sem_medicao`) |
| R5 | `temp_max_c >= temp_min_c` | 0 | marca (`max_menor_que_min`) |
| R6 | temperaturas entre −10 °C e 46 °C | 0 | marca (`temperatura_implausivel`) |
| R7 | precipitação entre 0 e 400 mm | 0 | marca (`precipitacao_implausivel`) |

As linhas marcadas ficam na Silver com o motivo em `dq_problemas`, e a Gold usa só `dq_ok = true`.
Resultado: **5.480 linhas, 5.480 com `dq_ok`**.

## Conferências

| Onde | Esperado | Obtido |
|---|---:|---:|
| landing → bronze: dias em cada resposta = dias do ano | 365 / 366 / 365 | 365 / 366 / 365, nas 5 cidades |
| bronze: linhas por cidade (3 anos, 1 extração) | 3 | 3 |
| bronze: linhas novas na 2ª execução do Job | 0 | 0 |
| silver: linhas | 5.480 | 5.480 (1.096 por cidade) |
| silver × bronze: linhas = `(cidade, data)` distintos da Bronze | igual | igual |
| silver: 2º `MERGE` | 0 linhas | 0 (e 0 linhas gravadas na 2ª execução do Job) |
| gold × silver: soma de `dias` por cidade nas duas Gold = linhas `dq_ok` | 1.096 | 1.096 nas 5 cidades |

`extraido_em` é a data no relógio do cluster (UTC).

## Execução do Job

Run completo do `pipeline_clima`: as cinco Bronzes, a Silver e a Gold com sucesso.

![Run do Job com todas as tasks verdes](docs/run_job_tasks_verdes.png)

## Resposta

2023 a 2025, somando os três anos:

| Cidade | Dias de chuva forte (≥ 30 mm) | Dias de calor extremo (máx ≥ 35 °C) | Chuva média anual |
|---|---:|---:|---:|
| Porto Alegre | 46 | 34 | 1.696 mm |
| Manaus | 12 | 82 | 1.714 mm |
| Belo Horizonte | 12 | 7 | 1.077 mm |
| Rio de Janeiro | 10 | 41 | 901 mm |
| Juiz de Fora | 7 | 2 | 1.145 mm |

- **Chuva forte:** Porto Alegre lidera com folga, com 18 dias só em 2023 e 16 em 2024 (o ano das enchentes no RS).
- **Calor extremo:** Manaus concentra os dias acima de 35 °C, sobretudo em 2023 (45) e 2024 (34); em 2025, ano bem
  mais chuvoso lá (2.318 mm), caiu para 3. O Rio vem em seguida e tem a maior máxima do período, 40,0 °C.
- **Juiz de Fora** é a mais amena: 7 dias de chuva forte e 2 de calor extremo em três anos.

O detalhe mês a mês está em `clima.gold.dias_extremos_por_mes`.

## Como rodar

```bash
databricks bundle validate -p lakehouse
databricks bundle deploy   -p lakehouse
databricks bundle run pipeline_clima -p lakehouse
# outro período, ou só reprocessar sem chamar a API:
databricks bundle run pipeline_clima -p lakehouse --params ano_inicio=2024,ano_fim=2025,extrair=nao
```

## Fonte e licença

Dados: [Open-Meteo.com](https://open-meteo.com/), licença CC BY 4.0, a partir de reanálises do ECMWF (ERA5) e do
Copernicus.
