CREATE TABLE meli_project.gold.dim_publicacion (
  publicacion_sk BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
  id_publicacion STRING COLLATE UTF8_BINARY,
  sku_catalogo STRING COLLATE UTF8_BINARY,
  titulo STRING COLLATE UTF8_BINARY,
  marca STRING COLLATE UTF8_BINARY,
  categoria_busqueda STRING COLLATE UTF8_BINARY,
  vendedor STRING COLLATE UTF8_BINARY,
  precio_actual DOUBLE,
  precio_anterior DOUBLE,
  descuento_pct_anunciado DOUBLE,
  es_full BOOLEAN,
  envio_gratis BOOLEAN,
  tiene_msi BOOLEAN,
  en_stock BOOLEAN,
  _row_hash STRING COLLATE UTF8_BINARY,
  fecha_inicio_vigencia TIMESTAMP,
  fecha_fin_vigencia TIMESTAMP,
  es_vigente BOOLEAN,
  url_publicacion STRING COLLATE UTF8_BINARY,
  url_imagen STRING COLLATE UTF8_BINARY)
USING delta
DEFAULT COLLATION UTF8_BINARY
CLUSTER BY AUTO
TBLPROPERTIES (
  'delta.checkpointPolicy' = 'v2',
  'delta.enableDeletionVectors' = 'true',
  'delta.enableInCommitTimestamps' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.identityColumns' = 'supported',
  'delta.feature.inCommitTimestamp' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.rowTracking' = 'supported',
  'delta.feature.v2Checkpoint' = 'supported',
  'delta.parquet.compression.codec' = 'zstd',
  'delta.parquet.format.version' = '2.12.0',
  'delta.parquet.format.version.afe.internal' = '2.12.0')
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
CREATE TABLE meli_project.gold.dim_publicacion (
  publicacion_sk BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
  id_publicacion STRING COLLATE UTF8_BINARY,
  sku_catalogo STRING COLLATE UTF8_BINARY,
  titulo STRING COLLATE UTF8_BINARY,
  marca STRING COLLATE UTF8_BINARY,
  categoria_busqueda STRING COLLATE UTF8_BINARY,
  vendedor STRING COLLATE UTF8_BINARY,
  precio_actual DOUBLE,
  precio_anterior DOUBLE,
  descuento_pct_anunciado DOUBLE,
  es_full BOOLEAN,
  envio_gratis BOOLEAN,
  tiene_msi BOOLEAN,
  en_stock BOOLEAN,
  _row_hash STRING COLLATE UTF8_BINARY,
  fecha_inicio_vigencia TIMESTAMP,
  fecha_fin_vigencia TIMESTAMP,
  es_vigente BOOLEAN,
  url_publicacion STRING COLLATE UTF8_BINARY,
  url_imagen STRING COLLATE UTF8_BINARY)
USING delta
DEFAULT COLLATION UTF8_BINARY
CLUSTER BY AUTO
TBLPROPERTIES (
  'delta.checkpointPolicy' = 'v2',
  'delta.enableDeletionVectors' = 'true',
  'delta.enableInCommitTimestamps' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.identityColumns' = 'supported',
  'delta.feature.inCommitTimestamp' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.rowTracking' = 'supported',
  'delta.feature.v2Checkpoint' = 'supported',
  'delta.parquet.compression.codec' = 'zstd',
  'delta.parquet.format.version' = '2.12.0',
  'delta.parquet.format.version.afe.internal' = '2.12.0')
////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
CREATE TABLE meli_project.gold.dim_publicacion (
  publicacion_sk BIGINT GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1),
  id_publicacion STRING COLLATE UTF8_BINARY,
  sku_catalogo STRING COLLATE UTF8_BINARY,
  titulo STRING COLLATE UTF8_BINARY,
  marca STRING COLLATE UTF8_BINARY,
  categoria_busqueda STRING COLLATE UTF8_BINARY,
  vendedor STRING COLLATE UTF8_BINARY,
  precio_actual DOUBLE,
  precio_anterior DOUBLE,
  descuento_pct_anunciado DOUBLE,
  es_full BOOLEAN,
  envio_gratis BOOLEAN,
  tiene_msi BOOLEAN,
  en_stock BOOLEAN,
  _row_hash STRING COLLATE UTF8_BINARY,
  fecha_inicio_vigencia TIMESTAMP,
  fecha_fin_vigencia TIMESTAMP,
  es_vigente BOOLEAN,
  url_publicacion STRING COLLATE UTF8_BINARY,
  url_imagen STRING COLLATE UTF8_BINARY)
USING delta
DEFAULT COLLATION UTF8_BINARY
CLUSTER BY AUTO
TBLPROPERTIES (
  'delta.checkpointPolicy' = 'v2',
  'delta.enableDeletionVectors' = 'true',
  'delta.enableInCommitTimestamps' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.identityColumns' = 'supported',
  'delta.feature.inCommitTimestamp' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.rowTracking' = 'supported',
  'delta.feature.v2Checkpoint' = 'supported',
  'delta.parquet.compression.codec' = 'zstd',
  'delta.parquet.format.version' = '2.12.0',
  'delta.parquet.format.version.afe.internal' = '2.12.0')
///////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////////
CREATE TABLE meli_project.gold.dim_fecha (
  fecha_sk INT,
  fecha DATE,
  anio INT,
  mes INT,
  dia INT,
  nombre_dia STRING COLLATE UTF8_BINARY,
  es_fin_de_semana BOOLEAN)
USING delta
DEFAULT COLLATION UTF8_BINARY
CLUSTER BY AUTO
TBLPROPERTIES (
  'delta.checkpointPolicy' = 'v2',
  'delta.enableDeletionVectors' = 'true',
  'delta.enableInCommitTimestamps' = 'true',
  'delta.enableRowTracking' = 'true',
  'delta.feature.appendOnly' = 'supported',
  'delta.feature.deletionVectors' = 'supported',
  'delta.feature.inCommitTimestamp' = 'supported',
  'delta.feature.invariants' = 'supported',
  'delta.feature.rowTracking' = 'supported',
  'delta.feature.v2Checkpoint' = 'supported',
  'delta.parquet.compression.codec' = 'zstd',
  'delta.parquet.format.version' = '2.12.0',
  'delta.parquet.format.version.afe.internal' = '2.12.0')
