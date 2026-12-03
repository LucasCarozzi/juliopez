# Evaluación Final Big Data – Forma C

**Estudiante:** Lucas Carozzi  
**Institución:** INACAP

## Objetivo

Analizar la saturación de las estaciones Bicing de Barcelona mediante datos obtenidos desde la API Citybikes, utilizando Apache Kafka y Spark Structured Streaming.

## Flujo de procesamiento

Citybikes → Python → Kafka → Spark → JSON → Google Sheets → Looker Studio.

## Configuración Kafka

- Tópico: `bicing_saturacion_LUCAS`
- Particiones: 3
- Factor de replicación: 1
- Clave: `station_id`

## Resultados

| Indicador | Valor |
|---|---:|
| Total de estaciones | 547 |
| Estaciones sin espacios libres | 22 |
| Estaciones con espacios libres | 525 |
| Porcentaje de saturación | 4,02 % |

## Archivos del proyecto

- `productor_citybikes.py`: extracción y publicación de datos.
- `procesamiento_spark.py`: procesamiento streaming.
- `indicadores_bicing.py`: cálculo de indicadores.
- `resultados/indicadores.json`: resultados obtenidos.
- `evidencias/`: capturas de ejecución.

## Dashboard

[Visualizar dashboard en Looker Studio](https://datastudio.google.com/reporting/b914a6c5-a8db-488f-b80c-1baa85473700)

## Instrucciones de ejecución

Con Kafka y Spark previamente iniciados:

1. Ejecutar el productor Python:

   ```bash
   python productor_citybikes.py
   ```

2. Ejecutar Spark Structured Streaming:

   ```bash
   /spark/bin/spark-submit --master local[1] --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py
   ```

3. Ejecutar el cálculo de indicadores:

   ```bash
   /spark/bin/spark-submit --master local[1] /tmp/indicadores_bicing.py
   ```

Los scripts Spark deben copiarse previamente al contenedor spark-master, en la carpeta /tmp.
