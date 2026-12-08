-- Databricks notebook source
USE CATALOG meli_project;
SHOW TABLES IN meli_project.gold;

-- COMMAND ----------

SELECT 
    table_name,
    ordinal_position,
    column_name,
    data_type
FROM meli_project.information_schema.columns
WHERE table_schema = 'gold'
ORDER BY table_name, ordinal_position;

-- COMMAND ----------

USE CATALOG meli_project;

CREATE SCHEMA IF NOT EXISTS meli_project.semantic
COMMENT 'Capa semántica gobernada para consumo de BI y analítica de negocio (desacoplada de Gold).';

-- COMMAND ----------

-- 1. Vista Dimensión Categoría
CREATE OR REPLACE VIEW meli_project.semantic.vw_dim_categoria AS
SELECT
    categoria_sk,
    categoria_busqueda AS categoria,
    vertical
FROM meli_project.gold.dim_categoria;

-- 2. Vista Dimensión Fecha
CREATE OR REPLACE VIEW meli_project.semantic.vw_dim_fecha AS
SELECT
    fecha_sk,
    fecha,
    anio,
    mes,
    dia,
    nombre_dia,
    es_fin_de_semana,
    CASE 
        WHEN fecha = DATE('2026-11-27') THEN 'Black Friday (27 Nov)'
        ELSE 'Pre-Black Friday (19-23 Nov)'
    END AS etapa_campana
FROM meli_project.gold.dim_fecha;

-- 3. Vista Dimensión Publicación (con atributos SCD Tipo 2 limpios, sin _row_hash)
CREATE OR REPLACE VIEW meli_project.semantic.vw_dim_publicacion AS
SELECT
    publicacion_sk,
    id_publicacion,
    sku_catalogo,
    titulo,
    marca,
    categoria_busqueda AS categoria,
    vendedor,
    url_publicacion,
    url_imagen,
    precio_actual AS precio_version,
    precio_anterior AS precio_anterior_version,
    descuento_pct_anunciado AS descuento_version_pct,
    es_full,
    envio_gratis,
    tiene_msi,
    en_stock,
    fecha_inicio_vigencia,
    fecha_fin_vigencia,
    es_vigente
FROM meli_project.gold.dim_publicacion;

-- 4. Vista Dimensión Vendedor
CREATE OR REPLACE VIEW meli_project.semantic.vw_dim_vendedor AS
SELECT
    vendedor_sk,
    vendedor_nombre,
    es_tienda_oficial,
    CASE 
        WHEN es_tienda_oficial = TRUE THEN 'Tienda Oficial'
        ELSE 'Vendedor Externo'
    END AS tipo_vendedor
FROM meli_project.gold.dim_vendedor;

-- 5. Vista Tabla de Hechos (sin metadatos técnicos _batch_id ni _ingestion_timestamp)
CREATE OR REPLACE VIEW meli_project.semantic.vw_fact_mercado_snapshots AS
SELECT
    snapshot_id,
    publicacion_sk,
    categoria_sk,
    vendedor_sk,
    fecha_sk,
    id_publicacion,
    precio_actual,
    precio_anterior,
    ahorro_absoluto,
    descuento_pct_anunciado,
    posicion_busqueda,
    cantidad_vendida,
    calificacion_promedio,
    total_evaluaciones,
    es_full,
    envio_gratis,
    tiene_msi,
    en_stock
FROM meli_project.gold.fact_mercado_snapshots;

-- COMMAND ----------

CREATE OR REPLACE VIEW meli_project.semantic.vw_mercado_black_friday_obt AS
SELECT
    d.fecha,
    d.nombre_dia,
    d.etapa_campana,
    c.categoria,
    c.vertical,
    p.id_publicacion,
    p.sku_catalogo,
    p.titulo,
    p.marca,
    p.url_publicacion,
    p.url_imagen,
    v.vendedor_nombre,
    v.tipo_vendedor,
    v.es_tienda_oficial,
    f.precio_actual,
    f.precio_anterior,
    f.ahorro_absoluto,
    f.descuento_pct_anunciado,
    f.posicion_busqueda,
    f.cantidad_vendida,
    f.calificacion_promedio,
    f.total_evaluaciones,
    f.es_full,
    f.envio_gratis,
    f.tiene_msi,
    f.en_stock
FROM meli_project.semantic.vw_fact_mercado_snapshots f
JOIN meli_project.semantic.vw_dim_fecha d       ON f.fecha_sk = d.fecha_sk
JOIN meli_project.semantic.vw_dim_categoria c   ON f.categoria_sk = c.categoria_sk
JOIN meli_project.semantic.vw_dim_publicacion p ON f.publicacion_sk = p.publicacion_sk
JOIN meli_project.semantic.vw_dim_vendedor v    ON f.vendedor_sk = v.vendedor_sk;

-- COMMAND ----------

SHOW VIEWS IN meli_project.semantic;

SELECT 
    etapa_campana,
    COUNT(*) AS snapshots,
    COUNT(DISTINCT id_publicacion) AS productos_unicos,
    ROUND(AVG(precio_actual), 2) AS precio_promedio_mxn,
    ROUND(AVG(descuento_pct_anunciado), 2) AS descuento_promedio_pct
FROM meli_project.semantic.vw_mercado_black_friday_obt
GROUP BY etapa_campana
ORDER BY etapa_campana DESC;