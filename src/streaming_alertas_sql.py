from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("StreamingAlertasTermicasSQL")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 1. Lectura continua desde Apache Kafka
kafka_stream_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "telemetria-sensores")
    .option("startingOffsets", "earliest")
    .load()
)

# 2. Registro de vista temporal y lógica de negocio en Spark SQL
kafka_stream_df.createOrReplaceTempView("kafka_raw")

alertas_df = spark.sql("""
    SELECT
        data.id_envio,
        data.id_ruta,
        data.temperatura_c,
        data.marca_tiempo
    FROM (
        SELECT from_json(
            CAST(value AS STRING),
            'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
        ) AS data
        FROM kafka_raw
    )
    WHERE data.temperatura_c > 8.0
""")

# 3. Escritura en HDFS en formato Parquet con checkpoint
query = (
    alertas_df.writeStream
    .outputMode("append")
    .format("parquet")
    .option("path", "hdfs://namenode:9000/datos/alertas_termicas/")
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_termicas/")
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
