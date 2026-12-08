-- Databricks notebook source
USE CATALOG meli_project;

CREATE TABLE IF NOT EXISTS meli_project.gold.dim_publicacion (
    publicacion_sk          BIGINT GENERATED ALWAYS AS IDENTITY,
    id_publicacion          STRING,
    sku_catalogo            STRING,
    titulo                  STRING,
    marca                   STRING,
    categoria_busqueda      STRING,
    vendedor                STRING,
    url_publicacion         STRING,
    url_imagen              STRING,
    precio_actual           DOUBLE,
    precio_anterior         DOUBLE,
    descuento_pct_anunciado DOUBLE,
    es_full                 BOOLEAN,
    envio_gratis            BOOLEAN,
    tiene_msi               BOOLEAN,
    en_stock                BOOLEAN,
    _row_hash               STRING,
    fecha_inicio_vigencia   TIMESTAMP,
    fecha_fin_vigencia      TIMESTAMP,
    es_vigente              BOOLEAN
) USING DELTA;


CREATE OR REPLACE TEMP VIEW vw_scd2_staged AS
WITH vw_silver_latest AS (
    SELECT *
    FROM meli_project.silver.meli_products_clean
    WHERE _ingestion_timestamp = (SELECT MAX(_ingestion_timestamp) FROM meli_project.silver.meli_products_clean)
),
incoming AS (
    SELECT
        id_publicacion, sku_catalogo, titulo, marca, categoria_busqueda, vendedor,
        url_publicacion, url_imagen,
        precio_actual, precio_anterior, descuento_pct_anunciado,
        es_full, envio_gratis, tiene_msi, en_stock, _ingestion_timestamp,
        SHA2(CONCAT_WS('||',
            COALESCE(CAST(precio_actual AS STRING), ''),
            COALESCE(CAST(precio_anterior AS STRING), ''),
            COALESCE(CAST(descuento_pct_anunciado AS STRING), ''),
            CAST(es_full AS STRING),
            CAST(envio_gratis AS STRING),
            CAST(tiene_msi AS STRING),
            CAST(en_stock AS STRING)
        ), 256) AS _row_hash,
        ROW_NUMBER() OVER (PARTITION BY id_publicacion ORDER BY posicion_busqueda ASC NULLS LAST) AS rn
    FROM vw_silver_latest
),
dedup_incoming AS (
    SELECT * FROM incoming WHERE rn = 1
)
SELECT
    i.id_publicacion AS merge_key,
    i.*
FROM dedup_incoming i
LEFT JOIN meli_project.gold.dim_publicacion d
    ON i.id_publicacion = d.id_publicacion AND d.es_vigente = TRUE
WHERE d.id_publicacion IS NULL OR d._row_hash <> i._row_hash

UNION ALL

SELECT
    NULL AS merge_key,
    i.*
FROM dedup_incoming i
INNER JOIN meli_project.gold.dim_publicacion d
    ON i.id_publicacion = d.id_publicacion AND d.es_vigente = TRUE
WHERE d._row_hash <> i._row_hash;

MERGE INTO meli_project.gold.dim_publicacion AS target
USING vw_scd2_staged AS source
ON target.id_publicacion = source.merge_key AND target.es_vigente = TRUE
WHEN MATCHED AND target._row_hash <> source._row_hash THEN
    UPDATE SET
        target.fecha_fin_vigencia = source._ingestion_timestamp,
        target.es_vigente = FALSE
WHEN NOT MATCHED THEN
    INSERT (
        id_publicacion, sku_catalogo, titulo, marca, categoria_busqueda, vendedor,
        url_publicacion, url_imagen,
        precio_actual, precio_anterior, descuento_pct_anunciado,
        es_full, envio_gratis, tiene_msi, en_stock, _row_hash,
        fecha_inicio_vigencia, fecha_fin_vigencia, es_vigente
    )
    VALUES (
        source.id_publicacion, source.sku_catalogo, source.titulo, source.marca,
        source.categoria_busqueda, source.vendedor, source.url_publicacion, source.url_imagen,
        source.precio_actual, source.precio_anterior,
        source.descuento_pct_anunciado, source.es_full, source.envio_gratis, source.tiene_msi,
        source.en_stock, source._row_hash, source._ingestion_timestamp,
        TIMESTAMP '9999-12-31 23:59:59', TRUE
    );

MERGE INTO meli_project.gold.dim_publicacion AS tgt
USING (
    SELECT 
        id_publicacion,
        MAX(url_publicacion) AS url_publicacion,
        MAX(url_imagen)      AS url_imagen
    FROM meli_project.silver.meli_products_clean
    GROUP BY id_publicacion
) AS src
ON tgt.id_publicacion = src.id_publicacion
WHEN MATCHED AND (tgt.url_publicacion IS NULL OR tgt.url_imagen IS NULL) THEN
    UPDATE SET
        tgt.url_publicacion = COALESCE(tgt.url_publicacion, src.url_publicacion),
        tgt.url_imagen      = COALESCE(tgt.url_imagen, src.url_imagen);