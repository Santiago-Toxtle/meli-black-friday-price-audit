-- Databricks notebook source
USE CATALOG meli_project;

CREATE TABLE IF NOT EXISTS meli_project.gold.dim_categoria (
    categoria_sk        BIGINT GENERATED ALWAYS AS IDENTITY,
    categoria_busqueda  STRING,
    vertical            STRING
) USING DELTA;

MERGE INTO meli_project.gold.dim_categoria AS target
USING (
    SELECT DISTINCT categoria_busqueda, 'Tecnología y Electrónica' AS vertical
    FROM meli_project.silver.meli_products_clean
    WHERE _ingestion_timestamp = (SELECT MAX(_ingestion_timestamp) FROM meli_project.silver.meli_products_clean)
) AS source
ON target.categoria_busqueda = source.categoria_busqueda
WHEN NOT MATCHED THEN
    INSERT (categoria_busqueda, vertical) VALUES (source.categoria_busqueda, source.vertical);