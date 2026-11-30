import datetime

from pyspark.sql import functions as F

from src.spark_session import get_spark

SILVER = "data/silver/inpc_mensual"
GOLD = "data/gold/inpc_indicadores"


def _var(actual, anterior):
    return F.round((actual / anterior - 1) * 100, 3)


def calcular(plata):
    base = plata.select("fecha", "concepto", "nivel", "padre", "indice").withColumn("anio", F.year("fecha"))
    mes_ant = plata.select(
        "concepto", F.add_months("fecha", 1).alias("fecha"), F.col("indice").alias("indice_mes_ant")
    )
    anio_ant = plata.select(
        "concepto", F.add_months("fecha", 12).alias("fecha"), F.col("indice").alias("indice_anio_ant")
    )
    dic_ant = plata.filter(F.month("fecha") == 12).select(
        "concepto", (F.year("fecha") + 1).alias("anio"), F.col("indice").alias("indice_dic_ant")
    )
    return (
        base.join(mes_ant, ["concepto", "fecha"], "left")
        .join(anio_ant, ["concepto", "fecha"], "left")
        .join(dic_ant, ["concepto", "anio"], "left")
        .select(
            "fecha",
            "concepto",
            "nivel",
            "padre",
            "indice",
            _var(F.col("indice"), F.col("indice_mes_ant")).alias("var_mensual_pct"),
            _var(F.col("indice"), F.col("indice_anio_ant")).alias("var_anual_pct"),
            _var(F.col("indice"), F.col("indice_dic_ant")).alias("var_acum_anual_pct"),
        )
    )


def main():
    spark = get_spark("gold-inpc")
    oro = calcular(spark.read.format("delta").load(SILVER))
    oro.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(GOLD)

    salida = spark.read.format("delta").load(GOLD)
    print("Filas en oro:", salida.count())
    print(
        "Nulos (esperado 7 / 84 / 84):",
        salida.filter(F.col("var_mensual_pct").isNull()).count(),
        salida.filter(F.col("var_anual_pct").isNull()).count(),
        salida.filter(F.col("var_acum_anual_pct").isNull()).count(),
    )
    fechas = [datetime.date(2024, 7, 1), datetime.date(2024, 8, 1), datetime.date(2026, 10, 1)]
    (
        salida.filter((F.col("concepto") == "INPC general") & F.col("fecha").isin(fechas))
        .select("fecha", "indice", "var_mensual_pct", "var_anual_pct", "var_acum_anual_pct")
        .orderBy("fecha")
        .show()
    )
    spark.stop()


if __name__ == "__main__":
    main()
