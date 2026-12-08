-- Databricks notebook source
USE CATALOG meli_project;

OPTIMIZE meli_project.bronze.meli_raw_products
ZORDER BY (_search_category, SKU);

OPTIMIZE meli_project.silver.meli_products_clean
ZORDER BY (categoria_busqueda, id_publicacion, es_full);

OPTIMIZE meli_project.gold.dim_publicacion
ZORDER BY (id_publicacion, es_vigente);

OPTIMIZE meli_project.gold.fact_mercado_snapshots
ZORDER BY (categoria_sk, es_full, id_publicacion);

-- COMMAND ----------

VACUUM meli_project.bronze.meli_raw_products RETAIN 168 HOURS;
VACUUM meli_project.silver.meli_products_clean RETAIN 168 HOURS;
VACUUM meli_project.gold.dim_publicacion RETAIN 168 HOURS;
VACUUM meli_project.gold.fact_mercado_snapshots RETAIN 168 HOURS;

-- COMMAND ----------

DESCRIBE HISTORY meli_project.gold.fact_mercado_snapshots LIMIT 5;