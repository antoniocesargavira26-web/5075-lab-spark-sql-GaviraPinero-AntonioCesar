# 5075-lab-spark-sql-GaviraPinero-AntonioCesar

Implementación de una arquitectura de procesamiento de datos unificada sobre **Apache Spark 3.5.3**, **Hadoop HDFS** y **Apache Kafka** orientada a la monitorización de cadena de frío en distribución farmacéutica:

* **Capa Batch (100% Spark SQL):** Depuración de registros históricos CSV en HDFS, cálculo de métricas operativas por ruta y zona, y materialización en formato columnar **Parquet** particionado.
* **Capa Streaming (Patrón híbrido `spark.sql()`):** Ingesta en tiempo casi real desde Apache Kafka, parseo de eventos JSON, filtrado de roturas térmicas (`temperatura_c > 8.0`) y persistencia tolerante a fallos en HDFS mediante *checkpointing*.

---

## Arquitectura y Estructura del Repositorio

### Servicios del Clúster (Docker Compose)

| Servicio | Contenedor | Puertos expuestos | Función en el pipeline |
| :--- | :--- | :--- | :--- |
| **Hadoop NameNode** | `namenode` | `9870` (Web UI), `9000` (RPC) | Sistema de archivos distribuido (capas Raw, Curated y Checkpoints) |
| **Hadoop DataNode** | `datanode` | — | Almacenamiento físico de bloques HDFS |
| **Apache Kafka** | `kafka` | `9092` (Host), `29092` (Interno) | Broker de mensajería en modo KRaft (`telemetria-sensores`) |
| **Spark Master** | `spark-master` | `8080` (Master UI), `7077` (Cluster), `4040` (App UI) | Coordinación de trabajos Batch y Structured Streaming |
| **Spark Worker** | `spark-worker` | `8081` (Worker UI) | Ejecución distribuida de tareas (2 cores, 2 GB RAM) |

### Estructura de Carpetas

```text
5075-lab-spark-sql-GaviraPinero-AntonioCesar/
├── .gitignore                      # Exclusión de logs, metadatos, metastore_db/, spark-warehouse/ y caché
├── README.md                       # Guía de despliegue, comandos ejecutados y conclusiones técnicas
├── docker-compose.yml
├── hadoop.env  
├── docs/
│   └── informe_evidencias.pdf      # Informe técnico con capturas comentadas (E1–E5) y referencias IEEE
├── sql/
│   └── etl_logistica.sql           # Pipeline Batch 100% Spark SQL (Fase 1)
└── src/
    └── streaming_alertas_sql.py    # Pipeline Structured Streaming híbrido Kafka + spark.sql() (Fase 2)
```

---

## Guía de Despliegue y Comandos Ejecutados

Todos los comandos están preparados para ejecutarse desde la terminal (PowerShell / Bash) en la raíz del repositorio.

### Fase 0: Preparación del entorno e ingesta inicial en HDFS

1. **Levantar la infraestructura contenedorizada y verificar estado:**
   ```bash
   docker compose up -d
   docker compose ps
   ```

2. **Crear la estructura de directorios en HDFS:**
   ```bash
   docker exec -it namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas
   ```

3. **Ingestar el dataset `telemetria_envios.csv` en la capa Bronce (`/datos/raw/`):**
   ```bash
   docker cp </ruta/de/tu/arhivo/> namenode:/tmp/
   docker exec -it namenode hdfs dfs -put -f /tmp/telemetria_envios.csv /datos/raw/
   docker exec -it namenode hdfs dfs -ls /datos/raw/
   ```

---

### Fase 1: Pipeline Batch 100% Spark SQL

1. **Copiar y ejecutar `sql/etl_logistica.sql` mediante `spark-sql`:**
   ```bash
   docker cp sql spark-master:/tmp/sql
   docker exec -it spark-master /opt/spark/bin/spark-sql -f /tmp/sql/etl_logistica.sql
   ```

2. **Verificar particiones por `zona` y ficheros Parquet en HDFS:**
   ```bash
   docker exec -it namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
   ```

3. **Ejecutar consulta de comprobación sobre la tabla materializada `resumen_rutas`:**
   ```bash
   docker exec -it spark-master /opt/spark/bin/spark-sql -e "SELECT * FROM resumen_rutas ORDER BY zona, id_ruta;"
   ```

---

### Fase 2: Streaming desde Kafka con Patrón Híbrido `spark.sql()`

1. **Crear el topic `telemetria-sensores` en Apache Kafka:**
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server localhost:9092 \
     --create --if-not-exists \
     --topic telemetria-sensores \
     --partitions 1 --replication-factor 1
   ```

2. **Copiar y lanzar `src/streaming_alertas_sql.py` con `spark-submit` (Terminal 1):**
   ```bash
   docker cp src spark-master:/tmp/src
   docker exec -it spark-master /opt/spark/bin/spark-submit \
     --master spark://spark-master:7077 \
     --conf spark.jars.ivy=/tmp/.ivy2 \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
     /tmp/src/streaming_alertas_sql.py
   ```

3. **Emitir 6 mensajes JSON de prueba desde el productor de consola (Terminal 2):**
   ```bash
   docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh \
     --bootstrap-server localhost:9092 \
     --topic telemetria-sensores
   ```
   Mensajes enviados (3 temperaturas normales y 3 alertas críticas `> 8.0 °C`):
   ```json
   {"id_envio": "ENV-001", "id_ruta": "R-NORTE", "temperatura_c": 4.2, "marca_tiempo": "2026-12-03T16:10:00Z"}
   {"id_envio": "ENV-002", "id_ruta": "R-SUR", "temperatura_c": 9.5, "marca_tiempo": "2026-12-03T16:10:05Z"}
   {"id_envio": "ENV-003", "id_ruta": "R-ESTE", "temperatura_c": 7.8, "marca_tiempo": "2026-12-03T16:10:10Z"}
   {"id_envio": "ENV-004", "id_ruta": "R-OESTE", "temperatura_c": 11.3, "marca_tiempo": "2026-12-03T16:10:15Z"}
   {"id_envio": "ENV-005", "id_ruta": "R-NORTE", "temperatura_c": 5.0, "marca_tiempo": "2026-12-03T16:10:20Z"}
   {"id_envio": "ENV-006", "id_ruta": "R-SUR", "temperatura_c": 8.4, "marca_tiempo": "2026-12-03T16:10:25Z"}
   ```

4. **Comprobar materialización selectiva en HDFS (Terminal 3):**
   ```bash
   docker exec -it namenode hdfs dfs -ls -R /datos/alertas_termicas/
   docker exec -it spark-master /opt/spark/bin/spark-sql -e 'SELECT * FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/` ORDER BY id_envio;'
   ```

5. **Prueba de resiliencia y recuperación mediante Checkpoint:**
   * Detener `spark-submit` en la Terminal 1 (`Ctrl + C`).
   * Enviar 2 nuevas alertas críticas desde el productor de Kafka (Terminal 2):
     ```json
     {"id_envio": "ENV-007", "id_ruta": "R-ESTE", "temperatura_c": 10.1, "marca_tiempo": "2026-12-03T16:15:00Z"}
     {"id_envio": "ENV-008", "id_ruta": "R-OESTE", "temperatura_c": 12.7, "marca_tiempo": "2026-12-03T16:15:10Z"}
     ```
   * Relanzar el proceso en la Terminal 1:
     ```bash
     docker exec -it spark-master /opt/spark/bin/spark-submit \
       --master spark://spark-master:7077 \
       --conf spark.jars.ivy=/tmp/.ivy2 \
       --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
       /tmp/src/streaming_alertas_sql.py
     ```
   * Verificar el avance de `offsets/` y `commits/` en `/checkpoints/alertas_termicas/` y confirmar ausencia de duplicados (5 registros totales):
     ```bash
     docker exec -it namenode hdfs dfs -ls -R /datos/alertas_termicas/ /checkpoints/alertas_termicas/
     docker exec -it spark-master /opt/spark/bin/spark-sql -e 'SELECT * FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/` ORDER BY id_envio;'
     ```

---

### Fase 3: Auditoría de Ejecución en Spark Web UI

1. **Abrir sesión interactiva en `spark-sql` y lanzar la consulta de agregación para inspeccionar `http://localhost:4040`:**
   ```bash
   docker exec -it spark-master /opt/spark/bin/spark-sql
   ```
   ```sql
   CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
   USING csv
   OPTIONS (
     path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
     header 'true',
     inferSchema 'true'
   );

   SELECT
     id_ruta,
     COUNT(*) AS total_envios,
     ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
     ROUND(AVG(temperatura_c), 2) AS temp_media_c,
     zona
   FROM telemetria_raw
   WHERE temperatura_c IS NOT NULL
     AND retraso_min >= 0
   GROUP BY id_ruta, zona;
   ```

---

## Conclusiones Técnicas

* **Unificación declarativa Batch y Streaming:** Apache Spark permite resolver tanto el procesamiento histórico como la detección de anomalías en tiempo real bajo un mismo motor distribuido y lenguaje SQL estándar (`spark-sql` en batch y `createOrReplaceTempView` + `spark.sql()` en streaming), evitando duplicar reglas de negocio entre código imperativo y consultas analíticas.
* **Optimización automática mediante Catalyst:** El análisis de `EXPLAIN EXTENDED` demuestra que el optimizador Catalyst aplica **Filter Pushdown** (descartando registros nulos o con retrasos negativos durante el escaneo inicial del CSV) y **Column Pruning** (leyendo únicamente las 4 columnas proyectadas), además de compilar operadores encadenados mediante `WholeStageCodegen`.
* **Eficiencia de almacenamiento columnar y particionado:** Persistir la capa *Curated* en formato **Parquet** comprimido con **Snappy** y particionado físicamente por `zona` (`zona=Centro/`, `zona=Este/`, `zona=Norte/`, `zona=Oeste/`, `zona=Sur/`) habilita **Partition Pruning**, reduciendo drásticamente el volumen de lectura en disco y red para consultas segmentadas.
* **Impacto del Shuffle en agregaciones distribuidas:** La inspección del DAG en la Spark Web UI evidencia cómo una operación `GROUP BY` divide el plan físico en dos etapas (`Stage 0` y `Stage 1`) separadas por un operador `Exchange`, responsable de redistribuir las claves por red tras realizar una pre-agregación parcial (`HashAggregate`) en cada ejecutor.
* **Tolerancia a fallos sin duplicados en Structured Streaming:** La combinación del log transaccional de salida (`_spark_metadata/`) con el directorio de *checkpoint* en HDFS (`offsets/` y `commits/`) garantiza procesamiento determinista *exactly-once* ante caídas o reinicios: al reanudarse, Spark retoma el consumo exactamente desde el último *offset* confirmado sin reprocesar alertas previas ni perder eventos acumulados durante la interrupción.