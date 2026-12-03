from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    row_number,
    current_timestamp,
    count,
    when,
    round,
    lit
)
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("Indicadores_Bicing_LUCAS")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

ORIGEN = "/tmp/bicing_eventos_LUCAS"
SALIDA = "/tmp/indicadores_bicing_LUCAS"

registros = spark.read.json(ORIGEN)

ventana = Window.partitionBy(
    "station_id"
).orderBy(
    col("last_reported").desc(),
    col("num_docks_available").desc(),
    col("num_bikes_available").desc()
)

ultimas = (
    registros
    .filter(
        col("station_id").isNotNull() &
        col("last_reported").isNotNull()
    )
    .withColumn(
        "rn",
        row_number().over(ventana)
    )
    .filter(col("rn") == 1)
    .drop("rn")
    .filter(col("num_docks_available") >= 0)
)

indicadores = ultimas.agg(
    count("*").alias("total_estaciones"),

    count(
        when(col("num_docks_available") == 0, 1)
    ).alias("estaciones_sin_espacios_libres"),

    count(
        when(col("num_docks_available") > 0, 1)
    ).alias("estaciones_con_espacios_libres")
)

indicadores = indicadores.withColumn(
    "porcentaje_estaciones_sin_espacios_libres",
    when(
        col("total_estaciones") > 0,
        round(
            col("estaciones_sin_espacios_libres") /
            col("total_estaciones") * 100,
            2
        )
    ).otherwise(lit(None).cast("double"))
)

indicadores = indicadores.withColumn(
    "fecha_calculo",
    current_timestamp()
)

indicadores = indicadores.select(
    "fecha_calculo",
    "total_estaciones",
    "estaciones_sin_espacios_libres",
    "estaciones_con_espacios_libres",
    "porcentaje_estaciones_sin_espacios_libres"
)

indicadores = indicadores.cache()
indicadores.count()

print("\n=== INDICADORES BICING - FORMA C ===")

indicadores.show(truncate=False)

indicadores.coalesce(1).write \
    .mode("overwrite") \
    .option("ignoreNullFields", "false") \
    .json(SALIDA)

print("\nJSON generado en: " + SALIDA)

spark.stop()
