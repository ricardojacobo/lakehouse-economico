from datetime import date

from src.gold_inpc import calcular


def serie(spark, concepto="A", meses=25, omitir=(), base=100.0):
    filas = []
    for i in range(meses):
        anio = 2023 + i // 12
        mes = i % 12 + 1
        if (anio, mes) in omitir:
            continue
        filas.append((date(anio, mes, 1), concepto, 1, None, base + i))
    return spark.createDataFrame(filas, "fecha date, concepto string, nivel int, padre string, indice double")


def fila(df, anio, mes):
    return df.filter(f"fecha = '{anio}-{mes:02d}-01'").collect()[0]


def test_primer_mes_no_tiene_variaciones(spark):
    r = fila(calcular(serie(spark)), 2023, 1)
    assert r["var_mensual_pct"] is None
    assert r["var_anual_pct"] is None
    assert r["var_acum_anual_pct"] is None


def test_variacion_mensual(spark):
    r = fila(calcular(serie(spark)), 2023, 2)
    assert r["var_mensual_pct"] == 1.0


def test_variacion_anual(spark):
    r = fila(calcular(serie(spark)), 2024, 1)
    assert r["var_anual_pct"] == 12.0


def test_acumulado_del_anio_contra_diciembre_anterior(spark):
    r = fila(calcular(serie(spark)), 2024, 3)
    assert r["var_acum_anual_pct"] == 2.703


def test_un_mes_faltante_no_desplaza_las_variaciones(spark):
    r = fila(calcular(serie(spark, omitir={(2023, 12)})), 2024, 1)
    assert r["var_mensual_pct"] is None
    assert r["var_anual_pct"] == 12.0


def test_conceptos_no_se_mezclan(spark):
    union = serie(spark, "A").unionByName(serie(spark, "B", base=1000.0))
    filas = calcular(union).filter("fecha = '2023-02-01'").collect()
    por_concepto = {r["concepto"]: r["var_mensual_pct"] for r in filas}
    assert por_concepto == {"A": 1.0, "B": 0.1}
