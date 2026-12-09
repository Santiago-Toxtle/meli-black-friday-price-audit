# Auditoría de Precios Mercado Libre — Black Friday 2026

## Resumen Ejecutivo y Problema de Negocio

Durante eventos comerciales de alta demanda como el **Black Friday** (27 de noviembre de 2026), para los consumidores resulta complejo distinguir entre un descuento genuino y una rebaja simulada mediante el incremento previo del precio base ("precios maquillados"). 

Este proyecto implementa una solución de **Ingeniería de Datos e Inteligencia de Negocios (BI) de extremo a extremo** para auditar longitudinalmente el comportamiento de precios y condiciones comerciales en **Mercado Libre México**. A través de cuatro cortes temporales estratégicos —tres previos al evento (**19, 21 y 23 de noviembre**) y uno durante el día central (**27 de noviembre de 2026**)— el sistema reconstruye la trazabilidad exacta SKU por SKU para determinar qué productos tuvieron una oferta real, cuáles mantuvieron su precio y cuáles fueron inflados. 

## Arquitectura de Datos y Estructura del Proyecto

![Arquitectura del Proyecto](img/Arquitectura_meli_project.png)

### Decisiones Arquitectónicas

| **Decisión Técnica** | **Justificación de Ingeniería y Negocio** |
| :--- | :--- |
| **Extracción Gestionada (Apify SDK)** | Delega el manejo de proxies, rotación de IPs y cambios en el DOM a un servicio gestionado, entregando JSON estructurado (`es_full`, `tiene_msi`, `precio_anterior`) listo para ingestar en Databricks. |
| **Aterrizaje directo en DBFS** | Centraliza la _Landing Zone_ dentro del entorno administrado de Databricks, eliminando latencia de red, configuraciones de permisos externos y costos de transferencia. |
| **Orquestación con Databricks Workflows** | Automatiza la ejecución secuencial de tareas con políticas nativas de reintento (_backoff_), monitoreo por paso y aislamiento de cómputo sin depender de una máquina local encendida. |
| **Arquitectura Medallion en Delta Lake** | Separa la inmutabilidad del dato crudo (`Bronze`), la estandarización (`Silver`) y el modelado analítico (`Gold`), garantizando transacciones ACID y auditoría de versiones. |
| **Separación en `DDL/` y `ETL/`** | Permite desplegar o reconstruir la estructura completa del catálogo (`CREATE TABLE` / `CREATE VIEW`) de forma independiente al código que procesa los lotes diarios. |
| **SCD Tipo 2 en `dim_publicacion`** | En una auditoría de precios, los atributos de una publicación cambian entre cortes (título, envío Full, MSI). Preservar el historial evita destruir la evidencia de cómo se ofrecía el artículo antes del Black Friday. |
| **Regla de "Producto Recurrente"** | Filtra publicaciones subidas únicamente el 27 de noviembre sin historial previo. Exigir presencia tanto en Pre-BF como en Black Friday|

```text
meli-black-friday-price-audit/
├── README.md
├── DDL/
│   ├── 00_setup_environment.sql
│   └── 04_semantic_layer.sql
├── ETL/
│   ├── 01_landing_to_bronze.py
│   ├── 02_bronze_to_silver.py
│   ├── gold/
│   │   ├── 03a_gold_dim_categoria.py
│   │   ├── 03b_gold_dim_vendedor.py
│   │   ├── 03c_gold_dim_fecha.py
│   │   ├── 03d_gold_dim_publicacion.py
│   │   └── 04_silver_to_gold_facts.py
│   └── 05_delta_optimization.py
├── Dashboards/
│   ├── Dashboard_pag1.png
│   └── Dashboard_pag2.png
├── img/
│   ├── Arquitectura_meli_project.png
│   └── Pipeline.png
├── schema/
│    └── schema_powerBI.png
└── data/
    └── sample.csv
```

## Desglose Técnico del Pipeline (DDL y ETL)

### 1. Capa de Definición (`DDL/`)

* **`00_setup_environment.sql`:** Inicializa el catálogo `meli_project` en Unity Catalog junto con los esquemas `bronze`, `silver` y `gold`, estableciendo las ubicaciones de almacenamiento.
* **`04_semantic_layer.sql`:** Define las vistas de negocio sobre la capa Gold (como `vw_dim_publicacion`). Encapsula en SQL la regla de recurrencia longitudinal, exponiendo hacia Power BI únicamente los productos que cuentan con trazabilidad comprobada entre Pre-Black Friday (19, 21 y 23 de nov) y Black Friday (27 de nov).  
  _Nota de orquestación: se ejecuta inmediatamente después de cargar la tabla de hechos._

### 2. Ingesta y Transformación (`ETL/01` y `ETL/02`)

* **`01_landing_to_bronze.py`:** Lee los archivos JSON crudos almacenados en Databricks provenientes de la extracción gestionada en Apify y los persiste en Delta Lake (`meli_project.bronze.publicaciones`).
* **`02_bronze_to_silver.py`:** Depura duplicados mediante funciones de ventana (`ROW_NUMBER`), estandariza cadenas de texto (`TRIM` / `UPPER` en marcas) y convierte precios y porcentajes a tipos numéricos (`DOUBLE`). Implementa limpieza defensiva mediante `COALESCE` (asignando `0.0` a descuentos vacíos y una imagen institucional de respaldo cuando una publicación carece de URL válida), asegurando que ninguna transformación posterior falle por valores nulos.

### 3. Modelado Dimensional (`ETL/gold/`)

Se implementó un **Modelo Estrella** separando las métricas transaccionales de los atributos descriptivos para evitar redundancia de texto y acelerar las consultas analíticas:

* **`03a_gold_dim_categoria.py`, `03b_gold_dim_vendedor.py` y `03c_gold_dim_fecha.py`:** Construyen los catálogos maestros con llaves subrogadas enteras (`categoria_sk`, `vendedor_sk`, `fecha_sk` en formato `YYYYMMDD`), permitiendo cruces rápidos sin depender de cadenas de texto largas.
* **`03d_gold_dim_publicacion.py` (SCD Tipo 2):**
  * Gestiona cada publicación mediante `MERGE INTO` en Delta Lake.
  * Al comparar cada nuevo corte contra los registros vigentes (`es_vigente = true`), si cambia algún atributo descriptivo o comercial (título, URL, envío Full o MSI), el pipeline cierra el registro anterior actualizando `fecha_fin` y marcando `es_vigente = false`, e inserta una nueva fila con una nueva llave subrogada (`publicacion_sk`), `fecha_inicio` actual y `es_vigente = true`.
* **`04_silver_to_gold_facts.py` (Tabla de Hechos):**
  * **`fact_mercado_snapshots`** cruza los registros limpios de Silver contra las llaves subrogadas vigentes de cada dimensión.
  * Almacena las métricas cuantitativas de cada captura (`snapshot_id`, `precio_actual`, `precio_anterior`, `ahorro_absoluto`, `descuento_pct_anunciado`, `posicion_busqueda`, `cantidad_vendida`, `calificacion_promedio`, `total_evaluaciones`) y las banderas operativas del momento (`es_full`, `envio_gratis`, `tiene_msi`, `en_stock`), particionada físicamente por `fecha_sk`.

## Optimizaciones de Almacenamiento y Cómputo (`05_delta_optimization.py`)

El pipeline incorpora prácticas de ingeniería diseñadas para escalar a millones de registros sin degradar el rendimiento:

1. **Compactación y Ordenamiento Multidimensional (`OPTIMIZE` + `Z-ORDER`):** Las ingestas por corte generan múltiples archivos pequeños en DBFS (_Small File Problem_), penalizando la lectura en Spark y en el SQL Warehouse. El notebook `05_delta_optimization.py` consolida los bloques físicos: `OPTIMIZE` agrupa los archivos pequeños en bloques óptimos y `Z-ORDER` co-localiza físicamente los registros por `id_publicacion`, maximizando el _Data Skipping_ (omisión de lectura de archivos irrelevantes) durante los `MERGE` de SCD Tipo 2 y los filtros por producto en Power BI.

```sql
OPTIMIZE meli_project.gold.fact_mercado_snapshots;
OPTIMIZE meli_project.gold.dim_publicacion Z-ORDER BY (id_publicacion);
```

2. **Higiene de Versiones Delta (`VACUUM`):** Elimina físicamente archivos huérfanos de transacciones antiguas fuera de la ventana de retención de 7 días, controlando el crecimiento del almacenamiento sin comprometer la recuperación reciente.

```sql
VACUUM meli_project.gold.fact_mercado_snapshots RETAIN 7 DAYS;
```

## Orquestación en Databricks Workflows

![Pipeline Databricks Workflows](img/Pipeline.png)

## Capa de Consumo y Visualización en Power BI

El tablero se conecta a Databricks mediante un **Serverless SQL Warehouse** para analizar en tiempo real los cortes auditados:

![Dashboard Página 1](Dashboards/meli_project_pages-02.png)

![Dashboard Página 2](Dashboards/meli_project_pages-02.png)

### Visuales HTML Dinámicos (`HTML Content` + DAX)

Para evitar la saturación de tarjetas nativas y resolver el renderizado de imágenes externas de resolución variable, se desarrollaron dos componentes HTML combinados con DAX:

* **`Foto Producto HTML`:** Centra la fotografía del artículo sin barras de desplazamiento (con respaldo automático si la URL falla) e integra un botón de acción directa (**`Ver en Mercado Libre`**) para validar la publicación original.
* **`Auditoria Precios HTML`:** Consolida en un contenedor limpio el título completo de la publicación, el comparativo directo **Pre Black Friday $\rightarrow$ Precio Black Friday**, la **Diferencia Real** en pesos mexicanos, el **Descuento Anunciado** y una píldora de veredicto calculada dinámicamente:
  * 🟢 **OFERTA REAL:** Variación real negativa (el precio bajó genuinamente respecto al promedio previo).
  * 🔴 **PRECIO INFLADO:** El precio en Black Friday superó al promedio Pre-BF.
  * 🟡 **SIN CAMBIO REAL:** Variación nula.

## Guía de Reproducción

1. **Inicialización del Entorno:** Ejecutar `DDL/00_setup_environment.sql` en Databricks para crear el catálogo `meli_project` y sus esquemas en Unity Catalog.
2. **Ejecución del Pipeline ETL:** Ejecutar en secuencia los scripts de `ETL/` (`01_landing_to_bronze.py` $\rightarrow$ `02_bronze_to_silver.py` $\rightarrow$ `03a` a `03d` $\rightarrow$ `04_silver_to_gold_facts.py`).
3. **Capa Semántica y Optimización:** Ejecutar `DDL/04_semantic_layer.sql` para habilitar las vistas de negocio y finalizar con `ETL/05_delta_optimization.py` para compactar los archivos Delta.
4. **Conexión en Power BI:** Abrir el reporte en Power BI Desktop y actualizar las credenciales del **Databricks Serverless SQL Warehouse** en _Configuración de origen de datos_.
