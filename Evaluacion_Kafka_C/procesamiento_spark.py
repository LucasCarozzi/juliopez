import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    BooleanType,
    ArrayType
)

BROKER = "kafka:9092"
TOPICO = "bicing_saturacion_LUCAS"

CHECKPOINT = "/tmp/checkpoint_bicing_json_LUCAS"

spark = (
    SparkSession.builder
    .master("local[1]")
    .appName("Bicing_Streaming_LUCAS")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([
    StructField(
        "station_id",
        StringType()
    ),
    StructField(
        "num_bikes_available",
        IntegerType()
    ),
    StructField(
        "num_docks_available",
        IntegerType()
    ),
    StructField(
        "is_installed",
        BooleanType()
    ),
    StructField(
        "is_renting",
        BooleanType()
    ),
    StructField(
        "is_returning",
        BooleanType()
    ),
    StructField(
        "last_reported",
        IntegerType()
    )
])

entrada = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        BROKER
    )
    .option(
        "subscribe",
        TOPICO
    )
    .option(
        "startingOffsets",
        "earliest"
    )
    .load()
)

estaciones = (
    entrada
    .select(
        from_json(
            col("value").cast("string"),
            esquema
        ).alias("estacion")
    )
    .select("estacion.*")
)

SALIDA = "/tmp/bicing_eventos_LUCAS"

consulta = (
    estaciones.writeStream
    .format("json")
    .outputMode("append")
    .option("path", SALIDA)
    .option("checkpointLocation", CHECKPOINT)
    .start()
)

consulta.awaitTermination()
