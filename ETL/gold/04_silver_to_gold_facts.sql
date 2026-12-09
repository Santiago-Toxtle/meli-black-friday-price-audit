# Databricks notebook source
%sql
USE CATALOG meli_project;

 CREATE TABLE IF NOT EXISTS meli_project.gold.fact_mercado_snapshots (
 snapshot_id             STRING,
 publicacion_sk          BIGINT,
 categoria_sk            BIGINT,
 vendedor_sk             BIGINT,
 fecha_sk                INT,
 id_publicacion          STRING,
 precio_actual           DOUBLE,
 precio_anterior         DOUBLE,
 ahorro_absoluto         DOUBLE,
 descuento_pct_anunciado DOUBLE,
 posicion_busqueda       INT,
 cantidad_vendida        BIGINT,
 calificacion_promedio   DOUBLE,
 total_evaluaciones      BIGINT,
 es_full                 BOOLEAN,
 envio_gratis            BOOLEAN,
 tiene_msi               BOOLEAN,
 en_stock                BOOLEAN,
 _batch_id               STRING,
 _ingestion_timestamp    TIMESTAMP
)
USING DELTA
PARTITIONED BY (fecha_sk);

# COMMAND ----------

 %sql
 CREATE OR REPLACE TEMP VIEW vw_silver_fact_batch AS
 SELECT *
 FROM meli_project.silver.meli_products_clean
 WHERE _ingestion_timestamp = (
     SELECT MAX(_ingestion_timestamp) FROM meli_project.silver.meli_products_clean
 );

DELETE FROM meli_project.gold.fact_mercado_snapshots
WHERE _batch_id IN (SELECT DISTINCT _batch_id FROM vw_silver_fact_batch);

INSERT INTO meli_project.gold.fact_mercado_snapshots
SELECT
    SHA2(CONCAT_WS('||', s.id_publicacion, s.categoria_busqueda, s._batch_id), 256) AS snapshot_id,
    p.publicacion_sk,
    c.categoria_sk,
    v.vendedor_sk,
    CAST(DATE_FORMAT(s._ingestion_date, 'yyyyMMdd') AS INT) AS fecha_sk,
    s.id_publicacion,
    s.precio_actual,
    s.precio_anterior,
    CASE
      WHEN s.precio_anterior IS NOT NULL AND s.precio_anterior > s.precio_actual
      THEN ROUND(s.precio_anterior - s.precio_actual, 2)
      ELSE 0.0
    END AS ahorro_absoluto,
    s.descuento_pct_anunciado,
    s.posicion_busqueda,
    s.cantidad_vendida,
    s.calificacion_promedio,
    s.total_evaluaciones,
    s.es_full,
    s.envio_gratis,
    s.tiene_msi,
    s.en_stock,
    s._batch_id,
    s._ingestion_timestamp
FROM vw_silver_fact_batch s
LEFT JOIN meli_project.gold.dim_publicacion p
     ON s.id_publicacion = p.id_publicacion AND p.es_vigente = TRUE
LEFT JOIN meli_project.gold.dim_categoria c
     ON s.categoria_busqueda = c.categoria_busqueda
LEFT JOIN meli_project.gold.dim_vendedor v
     ON s.vendedor = v.vendedor_nombre;

SELECT fecha_sk, COUNT(*) AS total_hechos FROM meli_project.gold.fact_mercado_snapshots GROUP BY fecha_sk;
