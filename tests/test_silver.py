from datetime import date, datetime

from src.calidad import verificar
from src.silver_inpc import transformar

PREFIJO = "Índice nacional de precios al consumidor (mensual), Resumen, Subíndices subyacente y complementarios, "


def bronce(spark, filas):
    return spark.createDataFrame(filas, ["FECHA", "CONCEPTO", "VALOR", "_ingest_ts"])


def plata(spark, filas):
    return spark.createDataFrame(filas, "fecha date, concepto string, indice double")


def test_tipos_y_jerarquia(spark):
    t = datetime(2026, 1, 1)
    df = bronce(spark, [
        ("01/01/2003", PREFIJO + "Precios al Consumidor (INPC)", "100.5", t),
        ("01/01/2003", PREFIJO + "Subyacente, Mercancías", "90.0", t),
    ])
    filas = {r["concepto"]: r for r in transformar(df).collect()}
    assert set(filas) == {"INPC general", "Mercancías"}
    assert filas["INPC general"]["fecha"] == date(2003, 1, 1)
    assert filas["INPC general"]["indice"] == 100.5
    assert filas["INPC general"]["nivel"] == 1
    assert filas["INPC general"]["padre"] is None
    assert filas["Mercancías"]["nivel"] == 2
    assert filas["Mercancías"]["padre"] == "Subyacente"


def test_deduplica_con_la_ingesta_mas_reciente(spark):
    df = bronce(spark, [
        ("01/01/2003", PREFIJO + "Subyacente", "100", datetime(2026, 1, 1)),
        ("01/01/2003", PREFIJO + "Subyacente", "101", datetime(2026, 2, 1)),
    ])
    filas = transformar(df).collect()
    assert len(filas) == 1
    assert filas[0]["indice"] == 101.0


def test_verificar_acepta_datos_buenos(spark):
    df = plata(spark, [
        (date(2003, 1, 1), "A", 100.0),
        (date(2003, 2, 1), "A", 101.0),
        (date(2003, 3, 1), "A", 102.0),
    ])
    assert verificar(df) == []


def test_verificar_detecta_nulos_y_meses_faltantes(spark):
    df = plata(spark, [
        (date(2003, 1, 1), "A", 100.0),
        (date(2003, 4, 1), "A", None),
    ])
    fallas = verificar(df)
    assert any("nulos" in f for f in fallas)
    assert any("meses faltantes" in f for f in fallas)


def test_verificar_detecta_duplicados_y_fechas_fuera_de_dia_1(spark):
    df = plata(spark, [
        (date(2003, 1, 1), "A", 100.0),
        (date(2003, 1, 1), "A", 100.0),
        (date(2003, 2, 15), "B", 100.0),
    ])
    fallas = verificar(df)
    assert any("duplicadas" in f for f in fallas)
    assert any("no son dia 1" in f for f in fallas)
