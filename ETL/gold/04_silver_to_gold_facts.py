# Databricks notebook source
# MAGIC %sql
# MAGIC USE CATALOG meli_project;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS meli_project.gold.fact_mercado_snapshots (
# MAGIC     snapshot_id             STRING,
# MAGIC     publicacion_sk          BIGINT,
# MAGIC     categoria_sk            BIGINT,
# MAGIC     vendedor_sk             BIGINT,
# MAGIC     fecha_sk                INT,
# MAGIC     id_publicacion          STRING,
# MAGIC     precio_actual           DOUBLE,
# MAGIC     precio_anterior         DOUBLE,
# MAGIC     ahorro_absoluto         DOUBLE,
# MAGIC     descuento_pct_anunciado DOUBLE,
# MAGIC     posicion_busqueda       INT,
# MAGIC     cantidad_vendida        BIGINT,
# MAGIC     calificacion_promedio   DOUBLE,
# MAGIC     total_evaluaciones      BIGINT,
# MAGIC     es_full                 BOOLEAN,
# MAGIC     envio_gratis            BOOLEAN,
# MAGIC     tiene_msi               BOOLEAN,
# MAGIC     en_stock                BOOLEAN,
# MAGIC     _batch_id               STRING,
# MAGIC     _ingestion_timestamp    TIMESTAMP
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (fecha_sk);

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW vw_silver_fact_batch AS
# MAGIC SELECT *
# MAGIC FROM meli_project.silver.meli_products_clean
# MAGIC WHERE _ingestion_timestamp = (
# MAGIC     SELECT MAX(_ingestion_timestamp) FROM meli_project.silver.meli_products_clean
# MAGIC );
# MAGIC
# MAGIC DELETE FROM meli_project.gold.fact_mercado_snapshots
# MAGIC WHERE _batch_id IN (SELECT DISTINCT _batch_id FROM vw_silver_fact_batch);
# MAGIC
# MAGIC INSERT INTO meli_project.gold.fact_mercado_snapshots
# MAGIC SELECT
# MAGIC     SHA2(CONCAT_WS('||', s.id_publicacion, s.categoria_busqueda, s._batch_id), 256) AS snapshot_id,
# MAGIC     p.publicacion_sk,
# MAGIC     c.categoria_sk,
# MAGIC     v.vendedor_sk,
# MAGIC     CAST(DATE_FORMAT(s._ingestion_date, 'yyyyMMdd') AS INT) AS fecha_sk,
# MAGIC     s.id_publicacion,
# MAGIC     s.precio_actual,
# MAGIC     s.precio_anterior,
# MAGIC     CASE
# MAGIC         WHEN s.precio_anterior IS NOT NULL AND s.precio_anterior > s.precio_actual
# MAGIC         THEN ROUND(s.precio_anterior - s.precio_actual, 2)
# MAGIC         ELSE 0.0
# MAGIC     END AS ahorro_absoluto,
# MAGIC     s.descuento_pct_anunciado,
# MAGIC     s.posicion_busqueda,
# MAGIC     s.cantidad_vendida,
# MAGIC     s.calificacion_promedio,
# MAGIC     s.total_evaluaciones,
# MAGIC     s.es_full,
# MAGIC     s.envio_gratis,
# MAGIC     s.tiene_msi,
# MAGIC     s.en_stock,
# MAGIC     s._batch_id,
# MAGIC     s._ingestion_timestamp
# MAGIC FROM vw_silver_fact_batch s
# MAGIC LEFT JOIN meli_project.gold.dim_publicacion p
# MAGIC     ON s.id_publicacion = p.id_publicacion AND p.es_vigente = TRUE
# MAGIC LEFT JOIN meli_project.gold.dim_categoria c
# MAGIC     ON s.categoria_busqueda = c.categoria_busqueda
# MAGIC LEFT JOIN meli_project.gold.dim_vendedor v
# MAGIC     ON s.vendedor = v.vendedor_nombre;
# MAGIC
# MAGIC SELECT fecha_sk, COUNT(*) AS total_hechos FROM meli_project.gold.fact_mercado_snapshots GROUP BY fecha_sk;