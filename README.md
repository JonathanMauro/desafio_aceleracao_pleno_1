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

| # | Regra | Violações | Ação |
|---|---|---:|---|
| R1 | chave `(cidade, data)` sem nulo e sem repetição | _a preencher após a execução_ | falha o Job |
| R2 | cada `(cidade, ano)` com todos os dias do ano | | falha o Job |
| R3 | `data` não está no futuro nem depois de `extraido_em` | | falha o Job |
| R4 | temperatura e precipitação não nulas | | marca (`sem_medicao`) |
| R5 | `temp_max_c >= temp_min_c` | | marca |
| R6 | temperaturas entre −10 °C e 46 °C | | marca |
| R7 | precipitação entre 0 e 400 mm | | marca |

As linhas marcadas ficam na Silver com o motivo em `dq_problemas`, e a Gold usa só `dq_ok = true`.

## Conferências

| Onde | Esperado | Obtido |
|---|---:|---:|
| landing: dias por arquivo = dias do ano | 365 / 366 | |
| bronze: linhas por cidade (1 extração) | 3 | |
| silver: linhas | 5.480 | |
| silver: 2º `MERGE` | 0 linhas | |
| gold: soma de `dias` por cidade = linhas `dq_ok` da Silver | igual | |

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
