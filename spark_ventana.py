from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, avg, round
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder \
    .appName("VentanaTemperaturaKafka") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperatura", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "host.docker.internal:9092") \
    .option("subscribe", "alertas-criticas") \
    .option("startingOffsets", "latest") \
    .load()

df_alertas = df_kafka.select(
    from_json(col("value").cast("string"), esquema).alias("data")
).select(
    col("data.sensor_id"),
    col("data.temperatura"),
    to_timestamp(col("data.timestamp")).alias("event_time")
)

ventana_media = df_alertas \
    .withWatermark("event_time", "30 seconds") \
    .groupBy(
        window(col("event_time"), "30 seconds", "10 seconds"),
        col("sensor_id")
    ) \
    .agg(round(avg("temperatura"), 2).alias("temp_media"))

query = ventana_media.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()