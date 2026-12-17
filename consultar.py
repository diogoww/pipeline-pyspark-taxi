"""Consulta o resultado do pipeline com Spark SQL."""

from pipeline import SAIDA_VALIDAS, criar_spark

spark = criar_spark()
spark.sparkContext.setLogLevel("ERROR")
spark.read.parquet(SAIDA_VALIDAS).createOrReplaceTempView("corridas")

print("Top 5 zonas de origem por faturamento")
spark.sql("""
    SELECT zona_origem,
           COUNT(*)                   AS corridas,
           SUM(valor_total)           AS faturamento,
           ROUND(AVG(valor_total), 2) AS ticket_medio
    FROM corridas
    GROUP BY zona_origem
    ORDER BY faturamento DESC
    LIMIT 5
""").show(truncate=False)

print("Forma de pagamento")
spark.sql("""
    SELECT forma_pagamento,
           COUNT(*)                                           AS corridas,
           ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 1)   AS percentual
    FROM corridas
    GROUP BY forma_pagamento
    ORDER BY corridas DESC
""").show()

print("Plano de execução com filtro de data (procure por PartitionFilters)")
spark.sql("""
    SELECT COUNT(*)
    FROM corridas
    WHERE data_corrida >= '2019-01-10' AND data_corrida < '2019-01-12'
""").explain()

spark.stop()
