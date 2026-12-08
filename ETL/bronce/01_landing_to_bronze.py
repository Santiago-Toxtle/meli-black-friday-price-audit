# Databricks notebook source
# MAGIC %pip install apify-client
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import os
import json
import uuid
from datetime import datetime, timezone
from apify_client import ApifyClient
from pyspark.sql import functions as F

APIFY_TOKEN = dbutils.secrets.get(scope="apify_scope", key="apify_token")
ACTOR_ID = "karamelo/mercadolibre-scraper-espanol-castellano"
CATALOG_NAME = "meli_project"

KEYWORDS = ["smartphone", "laptop", "tablet", "smartwatch"]
PAGINAS_POR_CATEGORIA = 1 

batch_id = str(uuid.uuid4())
ingestion_ts = datetime.now(timezone.utc)
ingestion_date_str = ingestion_ts.strftime("%Y-%m-%d")

client = ApifyClient(APIFY_TOKEN)
print(f"Listo | Batch ID: {batch_id} | Fecha: {ingestion_date_str}")

# COMMAND ----------

todos_los_items = []

for kw in KEYWORDS:
    print(f"Extrayendo categoría: {kw}...")
    run_input = {
        "country": "https://listado.mercadolibre.com.mx/",
        "extractProductDetails": False,
        "includeReviews": True,
        "keyword": kw,
        "maxPages": PAGINAS_POR_CATEGORIA,
        "maxItems": 24,
        "promoted": False,
        "sort": "relevance"
    }
    
    run = client.actor(ACTOR_ID).call(run_input=run_input, max_total_charge_usd=0.17)
    
    dataset_id = getattr(run, "default_dataset_id", None) or getattr(run, "defaultDatasetId", None)
    items = list(client.dataset(dataset_id).iterate_items())
    
    for item in items:
        item["_search_category"] = kw
        todos_los_items.append(item)
        
    print(f" -> Descargados: {len(items)} productos")

carpeta_landing = f"/Volumes/{CATALOG_NAME}/landing/meli_raw_files/ingestion_date={ingestion_date_str}"
os.makedirs(carpeta_landing, exist_ok=True)
ruta_archivo_landing = f"{carpeta_landing}/batch_{batch_id}.json"

with open(ruta_archivo_landing, "w", encoding="utf-8") as f:
    for record in todos_los_items:
        f.write(json.dumps(record, ensure_ascii=False) + "\n")

print(f"Archivo guardado en LANDING: {ruta_archivo_landing} ({len(todos_los_items)} registros)")

# COMMAND ----------

df_landing = spark.read.json(ruta_archivo_landing)

df_bronze = (
    df_landing
    .withColumn("_ingestion_date", F.lit(ingestion_date_str).cast("date"))
    .withColumn("_ingestion_timestamp", F.lit(ingestion_ts))
    .withColumn("_batch_id", F.lit(batch_id))
    .withColumn("_source_file", F.lit(ruta_archivo_landing))
)

(
    df_bronze.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .partitionBy("_ingestion_date")
    .saveAsTable(f"{CATALOG_NAME}.bronze.meli_raw_products")
)

print("¡Tabla BRONZE creada y cargada con éxito!")
df_bronze.printSchema()
display(spark.table(f"{CATALOG_NAME}.bronze.meli_raw_products").limit(10))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _ingestion_date, _search_category, COUNT(*) AS total_registros
# MAGIC FROM meli_project.bronze.meli_raw_products
# MAGIC GROUP BY _ingestion_date, _search_category
# MAGIC ORDER BY _search_category;