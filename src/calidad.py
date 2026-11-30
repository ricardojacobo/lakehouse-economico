from pyspark.sql import functions as F


def verificar(df):
    fallas = []
    if df.count() == 0:
        fallas.append("tabla vacia")
        return fallas

    nulos = df.filter(
        F.col("fecha").isNull() | F.col("concepto").isNull() | F.col("indice").isNull()
    ).count()
    if nulos:
        fallas.append(f"{nulos} filas con nulos")

    no_positivos = df.filter(F.col("indice") <= 0).count()
    if no_positivos:
        fallas.append(f"{no_positivos} filas con indice no positivo")

    duplicadas = df.groupBy("fecha", "concepto").count().filter("count > 1").count()
    if duplicadas:
        fallas.append(f"{duplicadas} combinaciones fecha-concepto duplicadas")

    fuera_de_dia_1 = df.filter(F.dayofmonth("fecha") != 1).count()
    if fuera_de_dia_1:
        fallas.append(f"{fuera_de_dia_1} fechas que no son dia 1")

    resumen = df.groupBy("concepto").agg(
        F.count("*").alias("n"), F.min("fecha").alias("minimo"), F.max("fecha").alias("maximo")
    )
    resumen = resumen.withColumn(
        "esperadas", F.round(F.months_between("maximo", "minimo")).cast("int") + 1
    )
    con_huecos = resumen.filter("n != esperadas").count()
    if con_huecos:
        fallas.append(f"{con_huecos} conceptos con meses faltantes")

    return fallas
