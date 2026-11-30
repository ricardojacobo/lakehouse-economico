import hashlib
import sys
import uuid
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from src.spark_session import get_spark

BRONZE = "data/bronze/inpc_mensual"


def sha256(ruta):
    h = hashlib.sha256()
    with open(ruta, "rb") as f:
        for bloque in iter(lambda: f.read(1024 * 1024), b""):
            h.update(bloque)
    return h.hexdigest()


def main(csv_path):
    archivo = Path(csv_path)
    huella = sha256(archivo)
    spark = get_spark("bronze-inpc")

    if Path(BRONZE).exists():
        ya = spark.read.format("delta").load(BRONZE).filter(F.col("_file_sha256") == huella).limit(1).count()
        if ya:
            print("Archivo ya ingerido (mismo sha256). No se escribe nada.")
            spark.stop()
            return

    df = spark.read.csv(str(archivo), header=True, inferSchema=False, encoding="UTF-8")
    df = (
        df.withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.lit(archivo.name))
        .withColumn("_file_sha256", F.lit(huella))
        .withColumn("_batch_id", F.lit(str(uuid.uuid4())))
    )
    df.write.format("delta").mode("append").save(BRONZE)

    out = spark.read.format("delta").load(BRONZE)
    print("Filas en bronce:", out.count())
    print("Columnas:", out.columns)
    DeltaTable.forPath(spark, BRONZE).history().select("version", "operation").show()
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1])
