from delta.tables import DeltaTable
from pyspark.sql import Window, functions as F

from src.calidad import verificar
from src.spark_session import get_spark

BRONZE = "data/bronze/inpc_mensual"
SILVER = "data/silver/inpc_mensual"


def transformar(bronce):
    jerarquia = F.split(F.regexp_replace("CONCEPTO", "^.*complementarios, ", ""), ", ")
    nombre = F.element_at(jerarquia, -1)
    df = bronce.select(
        F.to_date("FECHA", "dd/MM/yyyy").alias("fecha"),
        F.when(nombre == "Precios al Consumidor (INPC)", "INPC general").otherwise(nombre).alias("concepto"),
        F.size(jerarquia).alias("nivel"),
        F.when(F.size(jerarquia) > 1, F.element_at(jerarquia, 1)).alias("padre"),
        F.col("VALOR").cast("double").alias("indice"),
        F.col("_ingest_ts"),
    )
    ventana = Window.partitionBy("fecha", "concepto").orderBy(F.col("_ingest_ts").desc())
    return (
        df.withColumn("_rn", F.row_number().over(ventana))
        .filter("_rn = 1")
        .drop("_rn", "_ingest_ts")
    )


def main():
    spark = get_spark("silver-inpc")
    nuevo = transformar(spark.read.format("delta").load(BRONZE))

    if DeltaTable.isDeltaTable(spark, SILVER):
        destino = DeltaTable.forPath(spark, SILVER)
        (
            destino.alias("t")
            .merge(nuevo.alias("s"), "t.fecha = s.fecha AND t.concepto = s.concepto")
            .whenMatchedUpdateAll(condition="t.indice <> s.indice")
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        nuevo.write.format("delta").mode("overwrite").save(SILVER)

    salida = spark.read.format("delta").load(SILVER)
    print("Filas en plata:", salida.count())
    fallas = verificar(salida)
    print("Fallas de calidad:", fallas if fallas else "ninguna")
    DeltaTable.forPath(spark, SILVER).history().select("version", "operation").show()
    spark.stop()


if __name__ == "__main__":
    main()
