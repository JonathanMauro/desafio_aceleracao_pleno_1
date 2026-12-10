"""Configuração compartilhada do projeto: o catálogo, as cidades e as variáveis pedidas à API.

Este arquivo é um módulo Python comum (sem o cabeçalho "Databricks notebook source"),
importado pelos notebooks com `from cidades import ...`. Nova cidade = nova entrada em CIDADES,
nunca um notebook copiado.
"""

CATALOGO = "clima"
TOPICO = "clima_diario"

API = "https://archive-api.open-meteo.com/v1/archive"

# slug -> o que a API precisa saber. O slug vira pasta na landing, nome de tabela e valor da coluna `cidade`.
# Coordenadas do centro de cada cidade. O fuso define o que é "um dia" nas agregações diárias da API.
CIDADES = {
    "juiz_de_fora":   {"nome": "Juiz de Fora",   "uf": "MG", "lat": -21.7642, "lon": -43.3496, "fuso": "America/Sao_Paulo"},
    "rio_de_janeiro": {"nome": "Rio de Janeiro", "uf": "RJ", "lat": -22.9068, "lon": -43.1729, "fuso": "America/Sao_Paulo"},
    "belo_horizonte": {"nome": "Belo Horizonte", "uf": "MG", "lat": -19.9167, "lon": -43.9345, "fuso": "America/Sao_Paulo"},
    "manaus":         {"nome": "Manaus",         "uf": "AM", "lat": -3.1190,  "lon": -60.0217, "fuso": "America/Manaus"},
    "porto_alegre":   {"nome": "Porto Alegre",   "uf": "RS", "lat": -30.0346, "lon": -51.2177, "fuso": "America/Sao_Paulo"},
}

# Variáveis diárias pedidas à API (nomes da documentação do endpoint /v1/archive).
VARIAVEIS_DIARIAS = [
    "weather_code",
    "temperature_2m_max",
    "temperature_2m_min",
    "apparent_temperature_max",
    "precipitation_sum",
    "rain_sum",
    "precipitation_hours",
    "wind_speed_10m_max",
    "wind_gusts_10m_max",
]


def caminhos(cidade):
    """Tudo o que depende da cidade sai daqui: ninguém escolhe landing, checkpoint ou tabela à mão."""
    return {
        "landing": f"/Volumes/{CATALOGO}/bronze/landing/{TOPICO}/{cidade}",
        "ckpt":    f"/Volumes/{CATALOGO}/bronze/checkpoints/{TOPICO}/{cidade}",
        "tabela":  f"{CATALOGO}.bronze.{TOPICO}_{cidade}",
    }
