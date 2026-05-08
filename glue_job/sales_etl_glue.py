import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, to_date, year, month
from awsglue.dynamicframe import DynamicFrame


"""
    Pipeline ETL en AWS (Glue + S3 + Athena) con procesamiento de datos de ventas y optimización en Parquet.
"""

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)


# lectura desde glue Data Catalog de las tablas sales y produts en la database dbohio
dyf_sales = glueContext.create_dynamic_frame.from_catalog(
    database="sales_raw", 
    table_name="sales",
    transformation_ctx="dyf_sales"
)

dyf_products = glueContext.create_dynamic_frame.from_catalog(
    database="sales_raw",
    table_name="products",
    transformation_ctx="dyf_products"
)


# Conversion de DynamicFrames a  Spark Dataframes
sales_df = dyf_sales.toDF()
products_df = dyf_products.toDF()


# =========================
# Limpieza
# =========================
sales_df = sales_df.dropna(subset=["product_id", "price", "quantity"])
sales_df = sales_df.filter(col("date").isNotNull())

products_df = products_df.dropna(subset=["product_id"])
products_df = products_df.dropDuplicates(["product_id"])

sales_df = sales_df.withColumn("price", col("price").cast("double"))
sales_df = sales_df.withColumn("quantity", col("quantity").cast("int"))

# =========================
# Transformaciones
# =========================
sales_df = sales_df.withColumn("total", col("price") * col("quantity"))



sales_df = sales_df.withColumn(
    "date",
    to_date(col("date"), "yyyy-MM-dd")
)

# =========================
#  JOIN
# =========================
df = sales_df.join(products_df, on="product_id", how="inner")

# =========================
# Particiones
# =========================
df = df.withColumn("year", year(col("date")))
df = df.withColumn("month", month(col("date")))

df = df.repartition(10, "year", "month")

# Conversion a DynamicFrames ya que es requerido por las funciones de escritura de glue
dyf= DynamicFrame.fromDF(df, glueContext, "dyf")


# =========================
#  Escribir con Glue
# =========================
glueContext.write_dynamic_frame.from_options(
    frame=dyf,
    connection_type="s3",
    connection_options={
        "path": "s3://mi-bucket-curso-data-engineer/sales-pipeline/processed/",
        "partitionKeys": ["year", "month"]  #  equivalente a partitionBy
    },
    format="parquet",
    transformation_ctx="write_parquet"
)

job.commit()