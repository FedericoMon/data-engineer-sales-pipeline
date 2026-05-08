#  AWS Data Engineering Pipeline (Sales Analytics)

##  Descripción
Pipeline de datos end-to-end en AWS que simula un escenario de e-commerce.

##  Arquitectura

Dataset(generado) → Carga a S3(raw)  con Python (boto3) → AWS Glue (ETL) Script de pyspark utilizando el contexto de glue → Escritura en S3 desde glue (Parquet particionado) → Glue Crawler → Athena para validacion y consulta de analiticas

##  Tecnologías

- AWS S3
- AWS Glue (PySpark)
- AWS Athena
- AWS Crawler
- AWS Glue Data Catalog
- Python (boto3, pandas)

##  Funcionalidades

- Ingesta de datos a Data Lake en S3 
- Limpieza y transformación con Spark
- JOIN entre datasets median la columna product_id
- Particionamiento por fecha
- Optimización con Parquet
- Consultas SQL con Athena

##  Ejemplos de análisis

- Revenue mensual
- Top productos
- Métricas agregadas

##  Resultado

Pipeline escalable y optimizado para análisis en Data Lake.

