-- Databricks notebook source
USE CATALOG meli_project;

CREATE TABLE IF NOT EXISTS meli_project.gold.dim_vendedor (
    vendedor_sk         BIGINT GENERATED ALWAYS AS IDENTITY,
    vendedor_nombre     STRING,
    es_tienda_oficial   BOOLEAN
) USING DELTA;

MERGE INTO meli_project.gold.dim_vendedor AS target
USING (
    SELECT vendedor AS vendedor_nombre, MAX(es_tienda_oficial) AS es_tienda_oficial
    FROM meli_project.silver.meli_products_clean
    WHERE _ingestion_timestamp = (SELECT MAX(_ingestion_timestamp) FROM meli_project.silver.meli_products_clean)
    GROUP BY vendedor
) AS source
ON target.vendedor_nombre = source.vendedor_nombre
WHEN MATCHED AND target.es_tienda_oficial <> source.es_tienda_oficial THEN
    UPDATE SET target.es_tienda_oficial = source.es_tienda_oficial
WHEN NOT MATCHED THEN
    INSERT (vendedor_nombre, es_tienda_oficial) VALUES (source.vendedor_nombre, source.es_tienda_oficial);