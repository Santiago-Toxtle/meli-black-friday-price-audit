# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

spark.sql("USE CATALOG meli_project")

spark.sql("""
CREATE TABLE IF NOT EXISTS meli_project.silver.meli_products_clean (
    id_publicacion          STRING,
    sku_catalogo            STRING,
    categoria_busqueda      STRING,
    titulo                  STRING,
    marca                   STRING,
    precio_actual           DOUBLE,
    precio_anterior         DOUBLE,
    descuento_pct_anunciado DOUBLE,
    moneda                  STRING,
    es_full                 BOOLEAN,
    envio_gratis            BOOLEAN,
    es_tienda_oficial       BOOLEAN,
    en_stock                BOOLEAN,
    es_compra_internacional BOOLEAN,
    tiene_msi               BOOLEAN,
    vendedor                STRING,
    posicion_busqueda       INT,
    cantidad_vendida        BIGINT,
    calificacion_promedio   DOUBLE,
    total_evaluaciones      BIGINT,
    destacado               STRING,
    url_publicacion         STRING,
    url_imagen              STRING,
    _ingestion_date         DATE,
    _ingestion_timestamp    TIMESTAMP,
    _batch_id               STRING,
    _silver_processed_at    TIMESTAMP
)
USING DELTA
PARTITIONED BY (_ingestion_date)
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS meli_project.silver.meli_products_quarantine (
    id_publicacion          STRING,
    sku_catalogo            STRING,
    categoria_busqueda      STRING,
    titulo                  STRING,
    marca                   STRING,
    precio_actual           DOUBLE,
    precio_anterior         DOUBLE,
    descuento_pct_anunciado DOUBLE,
    moneda                  STRING,
    es_full                 BOOLEAN,
    envio_gratis            BOOLEAN,
    es_tienda_oficial       BOOLEAN,
    en_stock                BOOLEAN,
    es_compra_internacional BOOLEAN,
    tiene_msi               BOOLEAN,
    vendedor                STRING,
    posicion_busqueda       INT,
    cantidad_vendida        BIGINT,
    calificacion_promedio   DOUBLE,
    total_evaluaciones      BIGINT,
    destacado               STRING,
    url_publicacion         STRING,
    url_imagen              STRING,
    _ingestion_date         DATE,
    _ingestion_timestamp    TIMESTAMP,
    _batch_id               STRING,
    motivo_rechazo          STRING,
    _quarantined_at         TIMESTAMP
)
USING DELTA
PARTITIONED BY (_ingestion_date)
""")

if "url_imagen" not in spark.table("meli_project.silver.meli_products_clean").columns:
    spark.sql("ALTER TABLE meli_project.silver.meli_products_clean ADD COLUMNS (url_imagen STRING)")

if "url_imagen" not in spark.table("meli_project.silver.meli_products_quarantine").columns:
    spark.sql("ALTER TABLE meli_project.silver.meli_products_quarantine ADD COLUMNS (url_imagen STRING)")

# COMMAND ----------

# Filtrar únicamente el último lote ingerido en Bronze
df_bronze = spark.read.table("meli_project.bronze.meli_raw_products")
max_ts = df_bronze.agg(F.max("_ingestion_timestamp")).collect()[0][0]
df_latest = df_bronze.filter(F.col("_ingestion_timestamp") == F.lit(max_ts))

# Normalización de tipos y extracción de marca desde el título
patron_marcas = r"(?i)\b(apple|iphone|ipad|macbook|mac mini|samsung|galaxy|xiaomi|redmi|poco|motorola|moto|lenovo|hp|asus|dell|acer|huawei|honor|realme|oppo|vivo|redmagic|garmin|amazfit|sony|lg|msi|gigabyte|benq)\b"

df_parsed = (
    df_latest
    .select(
        F.coalesce(F.nullif(F.trim(F.col("idPublicacion")), F.lit("")), F.trim(F.col("SKU"))).alias("id_publicacion"),
        F.trim(F.col("SKU")).alias("sku_catalogo"),
        F.lower(F.trim(F.col("_search_category"))).alias("categoria_busqueda"),
        F.trim(F.col("articuloTitulo")).alias("titulo"),
        F.coalesce(
            F.nullif(F.initcap(F.regexp_extract(F.col("articuloTitulo"), patron_marcas, 1)), F.lit("")),
            F.lit("Otra / Genérica")
        ).alias("marca"),

        F.expr("TRY_CAST(REGEXP_REPLACE(REGEXP_REPLACE(nuevoPrecio, ',', '.'), '[^0-9.]', '') AS DOUBLE)").alias("precio_actual"),
        F.expr("TRY_CAST(REGEXP_REPLACE(REGEXP_REPLACE(precioAnterior, ',', '.'), '[^0-9.]', '') AS DOUBLE)").alias("precio_anterior"),
        F.expr("TRY_CAST(REGEXP_REPLACE(precioDiscount, '[^0-9.]', '') AS DOUBLE)").alias("descuento_pct_anunciado"),
        F.upper(F.trim(F.col("Moneda"))).alias("moneda"),

        F.when(F.upper(F.col("Envio")).contains("FULL"), F.lit(True)).otherwise(F.lit(False)).alias("es_full"),
        F.coalesce(F.col("envioGratis").cast("boolean"), F.lit(False)).alias("envio_gratis"),
        F.coalesce(F.col("esTiendaOficial").cast("boolean"), F.lit(False)).alias("es_tienda_oficial"),
        F.coalesce(F.col("enStock").cast("boolean"), F.lit(True)).alias("en_stock"),
        F.coalesce(F.col("esCompraInternacional").cast("boolean"), F.lit(False)).alias("es_compra_internacional"),
        F.when(F.lower(F.col("installments")).contains("sin intereses"), F.lit(True)).otherwise(F.lit(False)).alias("tiene_msi"),

        F.coalesce(F.nullif(F.trim(F.col("Vendedor")), F.lit("")), F.lit("Vendedor Independiente")).alias("vendedor"),
        F.expr("TRY_CAST(itemPosition AS INT)").alias("posicion_busqueda"),
        F.coalesce(F.expr("TRY_CAST(cantidadVendida AS BIGINT)"), F.lit(0)).alias("cantidad_vendida"),
        F.expr("TRY_CAST(produtoReviews AS DOUBLE)").alias("calificacion_promedio"),
        F.coalesce(F.expr("TRY_CAST(numeroEvaluaciones AS BIGINT)"), F.lit(0)).alias("total_evaluaciones"),
        F.trim(F.col("highlight")).alias("destacado"),
        F.trim(F.col("zProductoLink")).alias("url_publicacion"),
        F.trim(F.col("imgDireccion")).alias("url_imagen"),

        F.col("_ingestion_date"),
        F.col("_ingestion_timestamp"),
        F.col("_batch_id")
    )
)

window_dedup = (
    Window
    .partitionBy("id_publicacion", "categoria_busqueda")
    .orderBy(F.col("posicion_busqueda").asc_nulls_last())
)

df_staged = (
    df_parsed
    .withColumn("_rn", F.row_number().over(window_dedup))
    .withColumn(
        "errores_calidad",
        F.array_compact(
            F.array(
                F.when(F.col("id_publicacion").isNull() | (F.col("id_publicacion") == ""), F.lit("ID_PUBLICACION_NULO")),
                F.when(F.col("titulo").isNull() | (F.col("titulo") == ""), F.lit("TITULO_NULO")),
                F.when(F.col("precio_actual").isNull() | (F.col("precio_actual") <= 0), F.lit("PRECIO_INVALIDO_O_CERO")),
                F.when((F.col("moneda") != "MXN") | F.col("moneda").isNull(), F.lit("MONEDA_NO_MXN")),
                F.when(F.col("_rn") > 1, F.lit("DUPLICADO_EN_LOTE"))
            )
        )
    )
    .cache()
)

# COMMAND ----------

# Idempotencia eliminando registros previos del mismo batch_id
batch_ids = [row["_batch_id"] for row in df_staged.select("_batch_id").distinct().collect()]

if batch_ids:
    condicion_borrado = F.col("_batch_id").isin(batch_ids)
    DeltaTable.forName(spark, "meli_project.silver.meli_products_clean").delete(condicion_borrado)
    DeltaTable.forName(spark, "meli_project.silver.meli_products_quarantine").delete(condicion_borrado)

# 5. Clasificación hacia tabla limpia o cuarentena según reglas de calidad
columnas_base = [
    "id_publicacion", "sku_catalogo", "categoria_busqueda", "titulo", "marca",
    "precio_actual", "precio_anterior", "descuento_pct_anunciado", "moneda",
    "es_full", "envio_gratis", "es_tienda_oficial", "en_stock", "es_compra_internacional", "tiene_msi",
    "vendedor", "posicion_busqueda", "cantidad_vendida", "calificacion_promedio", "total_evaluaciones",
    "destacado", "url_publicacion", "url_imagen", "_ingestion_date", "_ingestion_timestamp", "_batch_id"
]

df_clean = (
    df_staged
    .filter(F.size("errores_calidad") == 0)
    .select(*columnas_base, F.current_timestamp().alias("_silver_processed_at"))
)

df_quarantine = (
    df_staged
    .filter(F.size("errores_calidad") > 0)
    .select(
        *columnas_base,
        F.array_join(F.col("errores_calidad"), " | ").alias("motivo_rechazo"),
        F.current_timestamp().alias("_quarantined_at")
    )
)

df_clean.write.format("delta").mode("append").saveAsTable("meli_project.silver.meli_products_clean")
df_quarantine.write.format("delta").mode("append").saveAsTable("meli_project.silver.meli_products_quarantine")

df_staged.unpersist()

# 6. Completar url_imagen cuando venga null
spark.sql("""
MERGE INTO meli_project.silver.meli_products_clean AS tgt
USING (
    SELECT 
        COALESCE(NULLIF(TRIM(idPublicacion), ''), TRIM(SKU)) AS id_publicacion,
        _batch_id,
        MAX(TRIM(imgDireccion)) AS url_imagen
    FROM meli_project.bronze.meli_raw_products
    WHERE imgDireccion IS NOT NULL AND TRIM(imgDireccion) <> ''
    GROUP BY 1, 2
) AS src
ON tgt.id_publicacion = src.id_publicacion AND tgt._batch_id = src._batch_id
WHEN MATCHED AND tgt.url_imagen IS NULL THEN
    UPDATE SET tgt.url_imagen = src.url_imagen
""")

# COMMAND ----------

total_clean = spark.read.table("meli_project.silver.meli_products_clean").count()
total_quarantine = spark.read.table("meli_project.silver.meli_products_quarantine").count()

print(f"Válidos (Silver Clean): {total_clean}")
print(f"Rechazados (Quarantine): {total_quarantine}")

(
    spark.read.table("meli_project.silver.meli_products_clean")
    .groupBy("categoria_busqueda", "es_full")
    .agg(
        F.count("*").alias("publicaciones"),
        F.round(F.median("precio_actual"), 2).alias("mediana_precio_mxn"),
        F.round(F.avg("precio_actual"), 2).alias("promedio_precio_mxn")
    )
    .orderBy("categoria_busqueda", F.col("es_full").desc())
    .show(truncate=False)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     id_publicacion, categoria_busqueda, marca, precio_actual, 
# MAGIC     descuento_pct_anunciado, es_full, envio_gratis, es_tienda_oficial, tiene_msi
# MAGIC FROM meli_project.silver.meli_products_clean
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     _ingestion_date,
# MAGIC     COUNT(*) AS registros_silver,
# MAGIC     COUNT(DISTINCT id_publicacion) AS publicaciones_unicas,
# MAGIC     SUM(CASE WHEN precio_actual IS NULL OR precio_actual <= 0 THEN 1 ELSE 0 END) AS precios_invalidos
# MAGIC FROM meli_project.silver.meli_products_clean
# MAGIC GROUP BY _ingestion_date
# MAGIC ORDER BY _ingestion_date;
