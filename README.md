# Auditoría de Precios Mercado Libre — Black Friday 2026

##  Resumen Ejecutivo y Problema de Negocio

Durante eventos comerciales de alta demanda como el **Black Friday** (27 de noviembre de 2026), los consumidores enfrentan una fuerte asimetría de información: resulta complejo distinguir entre un descuento genuino y una rebaja simulada mediante el incremento previo del precio base ("precios maquillados"). 

Este proyecto implementa una solución de **Ingeniería de Datos e Inteligencia de Negocios (BI) de extremo a extremo** para auditar longitudinalmente el comportamiento de precios y condiciones comerciales en **Mercado Libre México**. A través de cuatro cortes temporales estratégicos —tres previos al evento (**19, 21 y 23 de noviembre**) y uno durante el día central (**27 de noviembre de 2026**)— el sistema reconstruye la trazabilidad exacta SKU por SKU para determinar qué productos tuvieron una oferta real, cuáles mantuvieron su precio y cuáles fueron inflados. 

##  Arquitectura de Datos y Estructura del Proyecto

|**Decisión Técnica**|**Alternativa Descartada**|**Justificación de Ingeniería y Negocio**|
|---|---|---|
|**Consumo directo de API oficial**|Web Scraping HTML|Garantiza estabilidad estructural frente a cambios en el código web, evita bloqueos por _rate-limiting_ agresivo y entrega metadatos comerciales estructurados (`es_full`, `tiene_msi`, `precio_anterior`).|
|**Aterrizaje directo en DBFS**|Almacenamiento en nubes externas|Centraliza la _Landing Zone_ dentro del entorno administrado de Databricks, eliminando latencia de red, configuraciones de permisos externos y costos de transferencia.|
|**Orquestación con Databricks Workflows**|Scripts locales o programadores externos|Automatiza la ejecución secuencial de tareas con políticas nativas de reintento (_backoff_), monitoreo por paso y aislamiento de cómputo sin depender de una máquina local encendida.|
|**Arquitectura Medallion en Delta Lake**|Sobrescritura directa en tablas planas|Separa la inmutabilidad del dato crudo (`Bronze`), la estandarización (`Silver`) y el modelado analítico (`Gold`), garantizando transacciones ACID y auditoría de versiones.|
|**Separación en `ddl/` y `etl/`**|Scripts monolíticos mezclados|Permite desplegar o reconstruir la estructura completa del catálogo (`CREATE TABLE` / `CREATE VIEW`) de forma independiente al código que procesa los lotes diarios.|
|**SCD Tipo 2 en `dim_publicacion`**|SCD Tipo 1 (sobrescritura)|En una auditoría de precios, los atributos de una publicación cambian entre cortes (título, envío Full, MSI). Sobrescribir destruiría la evidencia de cómo se ofrecía el artículo antes del Black Friday.|
|**Regla de "Producto Recurrente"**|Analizar todo el catálogo crudo|Filtra publicaciones subidas únicamente el 27 de noviembre sin historial previo. Exigir presencia tanto en Pre-BF como en Black Friday asegura comparaciones matemáticas válidas sobre inventario constante.|

![[Arquitectura_meli_project.png]]

```` text
meli-black-friday-audit/ 
├── README.md    
├── ddl/          
│   ├── 00_setup_environment.sql  
│   └── 04_semantic_layer.sql    
├── etl/                                  
│   ├── 01_landing_to_bronze.py           
│   ├── 02_bronze_to_silver.py       
│   ├── gold/              
│   │   ├── 03a_gold_dim_categoria.py      
│   │   ├── 03b_gold_dim_vendedor.py       
│   │   ├── 03c_gold_dim_fecha.py          
│   │   ├── 03d_gold_dim_publicacion.py   
│   │   └── 04_silver_to_gold_facts.py   
│   └── 05_delta_optimization.py 
├── images/
│   ├── arquitectura.png               
│   └── dashboard.png               
└── data/
    └── sample.csv            
`````

### ¿Por qué tomamos estas decisiones arquitectónicas?

| **Decisión Técnica**                      | **Alternativa Descartada**               | **Justificación de Ingeniería y Negocio**                                                                                                                                                                   |
| ----------------------------------------- | ---------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Consumo directo de API oficial**        | Web Scraping HTML                        | Garantiza estabilidad estructural frente a cambios en el código web, evita bloqueos por _rate-limiting_ agresivo y entrega metadatos comerciales estructurados (`es_full`, `tiene_msi`, `precio_anterior`). |
| **Aterrizaje directo en Databricks**      | Almacenamiento en nubes externas         | Centraliza la _Landing Zone_ dentro del entorno administrado de Databricks, eliminando latencia de red y configuraciones de permisos externos                                                               |
| **Orquestación con Databricks Workflows** | Scripts locales o programadores externos | Automatiza la ejecución secuencial de tareas con políticas nativas de reintento (_backoff_), monitoreo por paso y aislamiento de cómputo sin depender de una máquina local encendida.                       |
| **Arquitectura Medallion en Delta Lake**  | Sobrescritura directa en tablas planas   | Separa la inmutabilidad del dato (`Bronze`), la estandarización (`Silver`) y el modelado analítico (`Gold`), garantizando transacciones ACID y auditoría de versiones.                                      |
| **Separación en `ddl/` y `etl/`**         | Scripts monolíticos mezclados            | Permite desplegar o reconstruir la estructura completa del catálogo (`CREATE TABLE` / `CREATE VIEW`) de forma independiente al código que procesa los lotes diarios.                                        |
| **SCD Tipo 2 en `dim_publicacion`**       | SCD Tipo 1 (sobrescritura)               | En una auditoría de precios, los atributos de una publicación cambian entre cortes (título, envío Full, MSI). Sobrescribir destruiría la evidencia de cómo se ofrecía el artículo antes del Black Friday.   |
| **Regla de "Producto Recurrente"**        | Analizar todo el catálogo crudo          | Exigir presencia tanto en Pre-BF como en Black Friday asegura comparaciones matemáticas válidas sobre inventario constante.                                                                                 |
## Desglose Técnico del Pipeline (DDL y ETL)

### 1. Capa de Definición (`ddl`)

+ **`00_setup_environment.sql`:** Inicializa el catálogo `meli_project` en Unity Catalog junto con los esquemas `bronze`, `silver` y `gold`, estableciendo las ubicaciones de estos.

+ **`04_semantic_layer.sql`:** Define las vistas de negocio sobre la capa Gold (como `vw_dim_publicacion`). Encapsula en SQL la regla de recurrencia longitudinal, exponiendo hacia Power BI únicamente los productos que cuentan con trazabilidad comprobada entre Pre-Black Friday (19, 21 y 23 de nov) y Black Friday (27 de nov). 
	_Nota de orquestación: se ejecuta inmediatamente después de cargar la tabla de hechos._

### 2. Ingesta y transformación (`etl/01` y `etl/02`)

+ **`01_landing_to_bronze.py:**
Lee los archivos JSON crudos almacenados en Databricks provenientes de la API de Mercado Libre en Apify y los persiste en Delta Lake (`meli_project.bronze.publicaciones`).

+ **`02_bronze_to_silver.py:`**
Depura duplicados, estandariza cadenas de texto (`TRIM` / `UPPER` en marcas) y convierte precios y porcentajes a tipos numéricos (`DOUBLE`).

Implementa limpieza defensiva mediante `COALESCE` (asignando `0.0` a descuentos vacíos y una imagen institucional de respaldo cuando una publicación carece de URL válida), asegurando que ninguna transformación posterior falle por valores nulos.

## 3. Modelado Dimensional (`gold/`)
Se implementó un **Modelo Estrella** separando las métricas transaccionales de los atributos descriptivos para evitar redundancia de texto y acelerar las consultas analíticas:

+ **`03a_gold_dim_categoria.py`, `03b_gold_dim_vendedor.py` y `03c_gold_dim_fecha.py`:** 
Construyen los catálogos maestros con llaves subrogadas enteras (`categoria_sk`, `vendedor_sk`, `fecha_sk` en formato `YYYYMMDD`), permitiendo cruces rápidos sin depender de cadenas de texto largas.

* **`03d_gold_dim_publicacion.py` (SCD Tipo 2):**

 + Gestiona  cada publicación mediante `MERGE INTO` en Delta Lake.
	 + Al comparar cada nuevo corte contra los registros vigentes (`es_vigente = true`), si cambia algún atributo descriptivo o comercial (título, URL, envío Full o MSI), el pipeline cierra el registro anterior actualizando `fecha_fin` y marcando `es_vigente = false`, e inserta una nueva fila con una nueva llave subrogada (`publicacion_sk`), `fecha_inicio` actual y `es_vigente = true`.

- **`04_silver_to_gold_facts.py` (Tabla de Hechos):**
    
    - **`fact_mercado_snapshots`** cruza los registros limpios de Silver contra las llaves subrogadas vigentes de cada dimensión.
        
    - Almacena las métricas cuantitativas de cada captura (`snapshot_id`, `precio_actual`, `precio_anterior`, `ahorro_absoluto`, `descuento_pct_anunciado`, `posicion_busqueda`, `cantidad_vendida`, `calificacion_promedio`, `total_evaluaciones`) y las banderas operativas del momento (`es_full`, `envio_gratis`, `tiene_msi`, `en_stock`), particionada físicamente por `fecha_sk`.


## Optimizaciones de Almacenamiento y Cómputo 
(`05_delta_optimization.py`)

El pipeline incorpora prácticas de ingeniería diseñadas para escalar a millones de registros sin degradar el rendimiento:

1.- **Compactación y Ordenamiento Multidimensional (`OPTIMIZE` + `Z-ORDER`):** Las ingestas por corte generan múltiples archivos pequeños en DBFS (_Small File Problem_), penalizando la lectura en Spark y en el SQL Warehouse. El notebook `05_delta_optimization.py` consolida los bloques físicos:

`OPTIMIZE` agrupa los archivos pequeños en bloques óptimos y `Z-ORDER` co-localiza físicamente los registros por `id_publicacion`, maximizando el _Data Skipping_ (omisión de lectura de archivos irrelevantes) durante los `MERGE` de SCD Tipo 2 y los filtros por producto en Power BI.

```sql
OPTIMIZE meli_project.gold.fact_mercado_snapshots;
OPTIMIZE meli_project.gold.dim_publicacion Z-ORDER BY (id_publicacion);
```

2-  **Higiene de Versiones Delta (`VACUUM`):**
```sql
VACUUM meli_project.gold.fact_mercado_snapshots RETAIN 7 DAYS;
```

Elimina físicamente archivos huérfanos de transacciones antiguas fuera de la ventana de retención de 7 días, controlando el crecimiento del almacenamiento sin comprometer la recuperación reciente.

## Pipeline 

![[Pipeline.png]]

### Capa de Consumo y Visualización en Power BI

El tablero se conecta a Databricks mediante un **Serverless SQL Warehouse**

![[Dashboard_pag1.png]]


![[Dashboard_pag2.png]]
### Visuales HTML Dinámicos (`HTML Content` + DAX)

Para evitar la saturación de tarjetas nativas y resolver el renderizado de imágenes externas de resolución variable, se desarrollaron dos componentes HTML combinado con DAX incluyendo:

+ **`Foto Producto HTML`:** Centra la fotografía del artículo sin barras de desplazamiento (con respaldo automático si la URL falla) e integra un botón de acción directa (**`Ver en Mercado Libre `**) para validar la publicación.

+ **`Auditoria Precios HTML`:** Consolida en un contenedor limpio el título completo de la publicación, el comparativo directo **Pre Black Friday $\rightarrow$ Precio Black Friday** , la **Diferencia Real** en pesos mexicanos, el **Descuento Anunciado** y una píldora de veredicto calculada dinámicamente:

- 🟢 **OFERTA REAL:** Variación real negativa
    
- 🔴 **PRECIO INFLADO:** El precio en Black Friday superó al promedio Pre-BF
    
- 🟡 **SIN CAMBIO REAL:** Variación nula



## Guía de Reproducción

1.- **Inicialización del Entorno:** E Ejecutar `ddl/00_setup_environment.sql` en Databricks para crear el catálogo `meli_project` y sus esquemas en Unity Catalog.

2.- Ejecución del Pipeline ETL: Ejecutar en secuencia los scripts de 
`etl/` (`01_landing_to_bronze.py` $\rightarrow$ `02_bronze_to_silver.py` $\rightarrow$ `03a` a `03d` $\rightarrow$ `04_silver_to_gold_facts.py`).
    
3.- **Capa Semántica y Optimización:** Ejecutar `ddl/04_semantic_layer.sql` para habilitar las vistas de negocio y finalizar con `etl/05_delta_optimization.py` para compactar los archivos Delta.
    
4.-  **Conexión en Power BI:** Abrir `meli_black_friday_price_audit.pbix` en Power BI Desktop y actualizar las credenciales del **Databricks Serverless SQL Warehouse** en _Configuración de origen de datos_.