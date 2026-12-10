from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("StreamingAlertasEnriquecidasSQL")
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

# Cargar el resumen histórico de rutas desde HDFS.
catalogo_rutas = spark.read.parquet(
    "hdfs://namenode:9000/datos/curated/resumen_rutas/"
)
catalogo_rutas.createOrReplaceTempView("catalogo_rutas")

alertas_df = spark.sql("""
    WITH mensajes AS (
        SELECT from_json(
            CAST(value AS STRING),
            'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
        ) AS evento
        FROM kafka_raw
    ),
    alertas_filtradas AS (
        SELECT evento.*
        FROM mensajes
        WHERE evento.temperatura_c > 8.0
    )
    SELECT
        a.id_envio,
        a.id_ruta,
        a.temperatura_c,
        a.marca_tiempo,
        c.zona,
        ROUND(a.temperatura_c - c.temp_media_c, 2) AS desviacion_c,
        CASE
            WHEN a.temperatura_c >= 12.0 THEN 'CRITICA'
            ELSE 'ALTA'
        END AS nivel_alerta
    FROM alertas_filtradas AS a
    LEFT JOIN catalogo_rutas AS c
        ON a.id_ruta = c.id_ruta
""")

# 3. Escritura en HDFS en formato Parquet con checkpoint
query = (
    alertas_df.writeStream
    .outputMode("append")
    .format("parquet")
    .option("path", "hdfs://namenode:9000/datos/alertas_enriquecidas/")
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_enriquecidas/")
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
