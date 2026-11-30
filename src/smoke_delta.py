from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (
    SparkSession.builder.master("local[4]")
    .appName("smoke-delta")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

ruta = "/tmp/smoke_delta"
df = spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], ["id", "letra"])
df.write.format("delta").mode("overwrite").save(ruta)

leido = spark.read.format("delta").load(ruta)
print("Filas leidas:", leido.count())
leido.orderBy("id").show()

spark.createDataFrame([(4, "d")], ["id", "letra"]).write.format("delta").mode("append").save(ruta)
print("Filas tras append:", spark.read.format("delta").load(ruta).count())

spark.sql(f"DESCRIBE HISTORY delta.`{ruta}`").select("version", "operation").show()
spark.stop()
