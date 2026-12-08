-- Databricks notebook source
USE CATALOG meli_project;

CREATE TABLE IF NOT EXISTS meli_project.gold.dim_fecha (
    fecha_sk            INT,
    fecha               DATE,
    anio                INT,
    mes                 INT,
    dia                 INT,
    nombre_dia          STRING,
    es_fin_de_semana    BOOLEAN
) USING DELTA;

MERGE INTO meli_project.gold.dim_fecha AS target
USING (
    SELECT DISTINCT
        CAST(DATE_FORMAT(_ingestion_date, 'yyyyMMdd') AS INT) AS fecha_sk,
        _ingestion_date AS fecha,
        YEAR(_ingestion_date) AS anio,
        MONTH(_ingestion_date) AS mes,
        DAY(_ingestion_date) AS dia,
        DATE_FORMAT(_ingestion_date, 'EEEE') AS nombre_dia,
        CASE WHEN DAYOFWEEK(_ingestion_date) IN (1, 7) THEN TRUE ELSE FALSE END AS es_fin_de_semana
    FROM meli_project.silver.meli_products_clean
    WHERE _ingestion_timestamp = (SELECT MAX(_ingestion_timestamp) FROM meli_project.silver.meli_products_clean)
) AS source
ON target.fecha_sk = source.fecha_sk
WHEN NOT MATCHED THEN
    INSERT (fecha_sk, fecha, anio, mes, dia, nombre_dia, es_fin_de_semana)
    VALUES (source.fecha_sk, source.fecha, source.anio, source.mes, source.dia, source.nombre_dia, source.es_fin_de_semana);