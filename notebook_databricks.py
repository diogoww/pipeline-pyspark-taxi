# Databricks notebook source
# MAGIC %md
# MAGIC # Pipeline de corridas de táxi no Databricks
# MAGIC
# MAGIC Usa as mesmas funções do `pipeline.py`. O que muda em relação à versão local:
# MAGIC
# MAGIC | Local | Databricks |
# MAGIC |---|---|
# MAGIC | Cria a `SparkSession` | A variável `spark` já existe |
# MAGIC | Arquivos em `dados/` | Arquivos em um **Volume** do Unity Catalog |
# MAGIC | `cache()` | Tabela intermediária `corridas_avaliadas` |
# MAGIC | Saída em Parquet | Tabelas **Delta** |

# COMMAND ----------

import gzip
import shutil
import urllib.request
from pathlib import Path

from pyspark.sql import functions as F

import pipeline as p

# ---------------- Configuração ----------------
CATALOGO = "workspace"
SCHEMA = "taxi"
VOLUME = "bruto"
BASE_URL = "https://github.com/DataTalksClub/nyc-tlc-data/releases/download"

PASTA = Path(f"/Volumes/{CATALOGO}/{SCHEMA}/{VOLUME}")
ARQ_GZ = PASTA / f"yellow_tripdata_{p.MES}.csv.gz"
ARQ_CSV = PASTA / f"yellow_tripdata_{p.MES}.csv"
ARQ_ZONAS = PASTA / "taxi_zone_lookup.csv"

TAB_AVALIADAS = f"{CATALOGO}.{SCHEMA}.corridas_avaliadas"
TAB_VALIDAS = f"{CATALOGO}.{SCHEMA}.corridas"
TAB_REJEITADAS = f"{CATALOGO}.{SCHEMA}.corridas_rejeitadas"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Criar o schema e o volume

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.{SCHEMA}.{VOLUME}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Baixar os dados
# MAGIC
# MAGIC Se o acesso à internet estiver bloqueado, baixe os dois arquivos no seu computador e envie
# MAGIC para o volume `workspace.taxi.bruto`, sem renomear. Depois rode esta célula de novo.

# COMMAND ----------


def baixar(url, destino):
    if destino.exists():
        print(f"Já existe: {destino}")
        return
    try:
        with urllib.request.urlopen(url, timeout=60) as origem, open(destino, "wb") as saida:
            shutil.copyfileobj(origem, saida)
    except OSError as erro:
        destino.unlink(missing_ok=True)
        raise RuntimeError(f"Não foi possível baixar. Envie o arquivo para {PASTA}: {url}") from erro
    print(f"Salvo: {destino}")


baixar(f"{BASE_URL}/misc/{ARQ_ZONAS.name}", ARQ_ZONAS)
baixar(f"{BASE_URL}/yellow/{ARQ_GZ.name}", ARQ_GZ)

# Descompacta para o Spark conseguir dividir a leitura em partições
with gzip.open(ARQ_GZ) as origem, open(ARQ_CSV, "wb") as saida:
    shutil.copyfileobj(origem, saida)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Ler, padronizar e validar

# COMMAND ----------

corridas = p.ler_corridas(spark, str(ARQ_CSV))
zonas = p.ler_zonas(spark, str(ARQ_ZONAS))
avaliadas = p.validar(p.adicionar_zonas(p.padronizar(corridas), zonas))

# Gravar aqui faz o papel do cache: o CSV é processado uma única vez
avaliadas.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TAB_AVALIADAS)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gravar válidas e rejeitadas

# COMMAND ----------

avaliadas = spark.table(TAB_AVALIADAS)

(
    avaliadas.where(F.size("motivos") == 0)
    .drop("motivos", "linha_corrompida")
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TAB_VALIDAS)
)
(
    avaliadas.where(F.size("motivos") > 0)
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(TAB_REJEITADAS)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Conferir a qualidade

# COMMAND ----------

lidas = avaliadas.count()
rejeitadas = spark.table(TAB_REJEITADAS).count()
relatorio = {
    "lidas": lidas,
    "validas": spark.table(TAB_VALIDAS).count(),
    "rejeitadas": rejeitadas,
    "taxa_rejeicao": round(rejeitadas / lidas, 4) if lidas else 0.0,
}
print(relatorio)
p.conferir(relatorio)

display(
    spark.table(TAB_REJEITADAS)
    .select(F.explode("motivos").alias("motivo"))
    .groupBy("motivo")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Consultar

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT zona_origem,
               COUNT(*)                   AS corridas,
               SUM(valor_total)           AS faturamento,
               ROUND(AVG(valor_total), 2) AS ticket_medio
        FROM {TAB_VALIDAS}
        GROUP BY zona_origem
        ORDER BY faturamento DESC
        LIMIT 5
    """)
)
