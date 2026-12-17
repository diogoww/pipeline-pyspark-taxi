"""Pipeline PySpark: lê, padroniza, valida e grava corridas de táxi de Nova York."""

import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# ---------------- Configuração ----------------
MES = "2019-01"
ARQ_CORRIDAS = f"dados/bruto/corridas_{MES}.csv"
ARQ_ZONAS = "dados/bruto/zonas.csv"
SAIDA_VALIDAS = "dados/saida/corridas"
SAIDA_REJEITADAS = "dados/saida/rejeitadas"
SAIDA_RELATORIO = "dados/saida/relatorio_qualidade.json"

MEMORIA = "3g"
LIMITE_REJEICAO = 0.05  # acima de 5% de rejeição, o pipeline falha

# Schema na mesma ordem e com os mesmos nomes do CSV.
# A última coluna não existe no arquivo: o Spark guarda nela as linhas que não conseguiu ler.
SCHEMA_CORRIDAS = """
    VendorID INT,
    tpep_pickup_datetime TIMESTAMP,
    tpep_dropoff_datetime TIMESTAMP,
    passenger_count INT,
    trip_distance DOUBLE,
    RatecodeID INT,
    store_and_fwd_flag STRING,
    PULocationID INT,
    DOLocationID INT,
    payment_type INT,
    fare_amount DECIMAL(10,2),
    extra DECIMAL(10,2),
    mta_tax DECIMAL(10,2),
    tip_amount DECIMAL(10,2),
    tolls_amount DECIMAL(10,2),
    improvement_surcharge DECIMAL(10,2),
    total_amount DECIMAL(10,2),
    congestion_surcharge DECIMAL(10,2),
    linha_corrompida STRING
"""
SCHEMA_ZONAS = "LocationID INT, Borough STRING, Zone STRING, service_zone STRING"

PAGAMENTOS = {
    1: "cartao",
    2: "dinheiro",
    3: "sem_cobranca",
    4: "contestada",
    5: "desconhecido",
    6: "cancelada",
}

# motivo da rejeição -> condição SQL que uma linha BOA precisa cumprir
REGRAS = {
    "linha_corrompida": "linha_corrompida IS NULL",
    "fora_do_mes": f"date_format(inicio_corrida, 'yyyy-MM') = '{MES}'",
    "duracao_invalida": "duracao_min > 0 AND duracao_min <= 720",
    "distancia_invalida": "distancia_milhas > 0 AND distancia_milhas <= 200",
    "valor_invalido": "valor_total > 0 AND valor_total <= 1000",
    "pagamento_desconhecido": "forma_pagamento IS NOT NULL",
    "zona_inexistente": "zona_origem IS NOT NULL AND zona_destino IS NOT NULL",
    "estornada": "NOT (valor_total > 0 AND menor_valor_corrida = -valor_total)",
    "duplicada": "copia = 1",
}

# Colunas que identificam uma corrida
CHAVE = ["id_fornecedor", "inicio_corrida", "fim_corrida", "id_zona_origem", "id_zona_destino"]


def criar_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("pipeline-taxi")
        .master("local[*]")
        .config("spark.driver.memory", MEMORIA)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


# ---------------- 1. Ler ----------------
def ler_corridas(spark: SparkSession, caminho: str) -> DataFrame:
    return (
        spark.read.schema(SCHEMA_CORRIDAS)
        .option("header", True)
        .option("enforceSchema", False)  # confere se o cabeçalho bate com o schema
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "linha_corrompida")
        .csv(caminho)
    )


def ler_zonas(spark: SparkSession, caminho: str) -> DataFrame:
    return spark.read.schema(SCHEMA_ZONAS).option("header", True).csv(caminho)


# ---------------- 2. Padronizar ----------------
def padronizar(corridas: DataFrame) -> DataFrame:
    """Nomes em português, tipos corretos, códigos traduzidos e colunas derivadas."""
    pagamentos = F.create_map(*[F.lit(x) for par in PAGAMENTOS.items() for x in par])
    segundos = F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")

    return corridas.select(
        F.col("VendorID").alias("id_fornecedor"),
        F.col("tpep_pickup_datetime").alias("inicio_corrida"),
        F.col("tpep_dropoff_datetime").alias("fim_corrida"),
        F.to_date("tpep_pickup_datetime").alias("data_corrida"),
        F.round(segundos / 60, 2).alias("duracao_min"),
        # O motorista digita esse campo; zero significa "não informado"
        F.when(F.col("passenger_count") > 0, F.col("passenger_count")).alias("qtd_passageiros"),
        F.col("trip_distance").alias("distancia_milhas"),
        F.col("PULocationID").alias("id_zona_origem"),
        F.col("DOLocationID").alias("id_zona_destino"),
        F.try_element_at(pagamentos, F.col("payment_type")).alias("forma_pagamento"),
        F.col("fare_amount").alias("valor_tarifa"),
        F.col("tip_amount").alias("valor_gorjeta"),
        F.col("tolls_amount").alias("valor_pedagio"),
        F.col("total_amount").alias("valor_total"),
        "linha_corrompida",
    )


def adicionar_zonas(corridas: DataFrame, zonas: DataFrame) -> DataFrame:
    """Troca o código pela descrição da zona, na origem e no destino."""
    for ponta in ("origem", "destino"):
        zona = zonas.select(
            F.col("LocationID").alias(f"id_zona_{ponta}"),
            F.trim("Borough").alias(f"distrito_{ponta}"),
            F.trim("Zone").alias(f"zona_{ponta}"),
        )
        corridas = corridas.join(F.broadcast(zona), f"id_zona_{ponta}", "left")
    return corridas


# ---------------- 3. Validar ----------------
def validar(corridas: DataFrame) -> DataFrame:
    """Cria a coluna `motivos`: lista das regras que a linha descumpriu (vazia = válida)."""
    mesma_corrida = Window.partitionBy(*CHAVE)
    linha_igual = Window.partitionBy(*CHAVE, "distancia_milhas", "valor_total").orderBy("forma_pagamento")

    falhas = [
        # coalesce: se o campo é nulo, a condição dá NULL, e isso conta como falha
        F.when(~F.coalesce(F.expr(condicao), F.lit(False)), F.lit(motivo))
        for motivo, condicao in REGRAS.items()
    ]
    return (
        corridas.withColumn("menor_valor_corrida", F.min("valor_total").over(mesma_corrida))
        .withColumn("copia", F.row_number().over(linha_igual))
        .withColumn("motivos", F.array_compact(F.array(*falhas)))
        .drop("menor_valor_corrida", "copia")
    )


# ---------------- 4. Gravar ----------------
def gravar(validadas: DataFrame) -> None:
    (
        validadas.where(F.size("motivos") == 0)
        .drop("motivos", "linha_corrompida")
        .repartition("data_corrida")  # um arquivo por dia, em vez de dezenas de pequenos
        .write.mode("overwrite")
        .partitionBy("data_corrida")
        .parquet(SAIDA_VALIDAS)
    )
    (
        validadas.where(F.size("motivos") > 0)
        .coalesce(1)
        .write.mode("overwrite")
        .parquet(SAIDA_REJEITADAS)
    )


def gerar_relatorio(spark: SparkSession, lidas: int) -> dict:
    """Conta o que foi realmente gravado e confere com o total lido."""
    validas = spark.read.parquet(SAIDA_VALIDAS).count()
    rejeitadas_df = spark.read.parquet(SAIDA_REJEITADAS)
    rejeitadas = rejeitadas_df.count()
    por_motivo = (
        rejeitadas_df.select(F.explode("motivos").alias("motivo"))
        .groupBy("motivo")
        .count()
        .orderBy(F.desc("count"))
        .collect()
    )
    relatorio = {
        "mes": MES,
        "lidas": lidas,
        "validas": validas,
        "rejeitadas": rejeitadas,
        "taxa_rejeicao": round(rejeitadas / lidas, 4) if lidas else 0.0,
        "por_motivo": {linha["motivo"]: linha["count"] for linha in por_motivo},
    }
    Path(SAIDA_RELATORIO).write_text(json.dumps(relatorio, indent=2), encoding="utf-8")
    return relatorio


def conferir(relatorio: dict) -> None:
    """Interrompe com erro se o resultado não for confiável."""
    if relatorio["lidas"] == 0:
        raise RuntimeError("Nenhuma linha lida")
    if relatorio["lidas"] != relatorio["validas"] + relatorio["rejeitadas"]:
        raise RuntimeError("Linhas lidas não batem com válidas + rejeitadas")
    if relatorio["taxa_rejeicao"] > LIMITE_REJEICAO:
        raise RuntimeError(f"Taxa de rejeição acima do limite: {relatorio['taxa_rejeicao']:.2%}")


def main() -> None:
    spark = criar_spark()
    spark.sparkContext.setLogLevel("ERROR")

    corridas = ler_corridas(spark, ARQ_CORRIDAS)
    zonas = ler_zonas(spark, ARQ_ZONAS)

    padronizadas = adicionar_zonas(padronizar(corridas), zonas)
    # cache: o resultado é usado três vezes (contagem, válidas e rejeitadas)
    validadas = validar(padronizadas).cache()
    lidas = validadas.count()

    gravar(validadas)
    relatorio = gerar_relatorio(spark, lidas)
    print(json.dumps(relatorio, indent=2))
    conferir(relatorio)

    spark.stop()


if __name__ == "__main__":
    main()
