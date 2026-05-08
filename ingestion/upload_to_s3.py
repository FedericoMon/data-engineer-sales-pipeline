import boto3

s3 = boto3.client('s3')

BUCKET = "mi-bucket-curso-data-engineer"

# Subir datos RAW
s3.upload_file("data/products.csv", BUCKET, "sales-pipeline/raw/products/products.csv")
s3.upload_file("data/sales.csv", BUCKET, "sales-pipeline/raw/sales/sales.csv")

print("Datos cargados a S3 (raw)")