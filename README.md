# LensData · análisis del rendimiento de vídeos

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white) ![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white) ![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8)

LensData parte de publicaciones de una tienda ficticia en TikTok e Instagram. Después de varios meses trabajando en la creación de contenido para una tienda, me surgió una pregunta: ¿qué tipo de contenido funciona mejor en cada red social?

Para comparar las categorías en las mismas condiciones, analizamos las interacciones por cada 100 reproducciones al tercer día de vida de cada vídeo. El pipeline carga los datos en Bronze, los limpia y consolida en Silver mediante Delta MERGE y calcula las métricas de negocio en Gold.

Mini proyecto **DP-750**, con una muestra sintética de 40 publicaciones y 12 días de mediciones. La ingesta se automatiza mediante Lakeflow Jobs y los resultados se consultan en un dashboard de Databricks.

![Dashboard de LensData](img/f21-dashboard-completo.png)

Para el desarrollo utilizamos Databricks Free Edition con cómputo serverless, ya que nos permite trabajar con las herramientas necesarias para construir el pipeline y responder nuestras preguntas de negocio.

## Arquitectura

```mermaid
flowchart LR
    CSV["CSV por lotes<br/>Volumen de Unity Catalog"] --> AL["Auto Loader<br/>availableNow"]
    AL --> B["Bronze · Delta Lake<br/>Valores originales y procedencia"]
    AL --> CP["Checkpoint persistente"]
    B --> S["Silver · Tipado y calidad"]
    S --> R["Resolución por clave y versión"]
    R --> M["Delta MERGE"]
    M --> V["Silver · Mediciones vigentes"]
    M --> C["Registro de conflictos y archivos"]
    S --> Q["Rechazados"]
    V --> G["Gold · Métricas por vídeo, categoría y plataforma"]
    S -->|Publicaciones válidas| G
    G --> BI["Databricks AI/BI Dashboard"]
    CSV -. llegada de archivos .-> J["Lakeflow Jobs"]
    J -. orquesta .-> AL
    J -. orquesta .-> S
    J -. orquesta .-> M
    J -. orquesta y valida .-> G
```

Los archivos de mediciones se conservan por lotes en `recepcion/mediciones/`. Bronze almacena los campos como cadenas y registra `_metadata.file_path` en `_source_file`. Silver conserva los rechazos con su motivo y procedencia.

## Resultados y validaciones

| Comprobación | Resultado |
| --- | --- |
| Archivos de mediciones procesados | 17 CSV |
| Filas en Bronze | 476 |
| Repetición sin archivos nuevos | 471 → 471 filas |
| Publicaciones Silver | 40 válidas, 0 rechazadas |
| Mediciones Silver intermedias | 472 válidas, 4 rechazadas |
| Consolidación Silver | 469 mediciones vigentes, 0 conflictos registrados |
| Pruebas de MERGE | 7 escenarios de integración ejecutados |
| Gold | 469 mediciones por vídeo y fecha, 8 combinaciones de categoría y plataforma, 2 plataformas |
| Cobertura al tercer día | 39 de 40 publicaciones (97,5 %) |
| Lakeflow | Ejecución automática, repetición sin nuevas entradas y recuperación mediante Repair run |

En las pruebas del pipeline se comprueba que la corrección v2 de `tiktok/V000/2026-11-01` prevalece sobre el original y su reenvío v1. Las pruebas de integración comprobaron inserción, corrección, reenvíos, versiones antiguas, conflictos e idempotencia sobre tablas Delta de prueba.

![Validación y recuento de registros rechazados en Silver](img/f10-validacion-rechazos.png)

![Ejecución automática por llegada de archivos](img/f19-ejecucion-automatica.png)

![Recuperación del Job](img/f20-job-reparado.png)

## Análisis de interacción

Las tablas Gold permiten consultar la evolución de cada vídeo y comparar categorías y plataformas al tercer día, sin sumar métricas acumuladas de fechas distintas.

| Plataforma | Vídeos medidos | Reproducciones | Interacciones | Tasa de interacción |
| --- | ---: | ---: | ---: | ---: |
| Instagram | 20/20 | 3612 | 243 | 6,73 % |
| TikTok | 19/20 | 5107 | 353 | 6,91 % |

En el resultado final, regalos obtiene la mayor tasa de interacción en TikTok (7,12 %) y comida asiática en Instagram (7,00 %). En conjunto, el dashboard muestra 596 interacciones, un engagement del 6,84 % y una cobertura del 97,5 % al tercer día. Son resultados de una muestra sintética, no de redes sociales reales.

El dashboard utiliza cuatro datasets SQL sobre las tres tablas Gold. Incluye indicadores, comparación por categoría y plataforma, evolución por vídeo y cobertura.

## Pruebas automáticas e integración continua

La primera ampliación de LensData incorpora 12 pruebas con pytest sobre la calidad de Silver, la resolución de versiones y las métricas Gold. Utilizamos PySpark local en un entorno independiente de Databricks Connect. Ruff revisa los scripts Python y GitHub Actions ejecuta ambas comprobaciones en cada push a las ramas configuradas y en los pull requests a `main`.

Las 12 pruebas pasan tanto en Windows como en [GitHub Actions](https://github.com/lorenleey/LensData/actions/runs/46984445128).

## Tecnologías

| Herramienta | Uso en el proyecto |
| --- | --- |
| Databricks y Unity Catalog | Volumen de recepción y tablas de las tres capas |
| Databricks Connect y VS Code | Desarrollo y ejecución remota de notebooks |
| PySpark y Auto Loader | Lectura recursiva e ingesta incremental de CSV |
| Delta Lake | Almacenamiento de Bronze, Silver y Gold |
| Window Functions | Selección de la versión válida más reciente por clave |
| Delta MERGE | Inserciones y actualizaciones condicionadas por versión |
| Lakeflow Jobs y Declarative Automation Bundles | Orquestación, despliegue y recuperación de tareas |
| Databricks AI/BI y SQL | Consultas y visualización de los resultados Gold |
| pytest y PySpark local | Pruebas automáticas de las transformaciones |
| Ruff y GitHub Actions | Calidad del código e integración continua |

## Archivos del trabajo realizado

| Ruta | Contenido |
| --- | --- |
| [`config/bronze.json`](config/bronze.json) | Rutas, tablas, checkpoints y esquemas de entrada |
| [`data/sample/`](data/sample/) | Publicaciones y lotes CSV de prueba ([descripción de los lotes](data/README.md)) |
| [`01_ingestar_publicaciones.ipynb`](notebooks/bronze/01_ingestar_publicaciones.ipynb) | Carga de publicaciones en Bronze |
| [`02_ingestar_mediciones.ipynb`](notebooks/bronze/02_ingestar_mediciones.ipynb) | Ingesta incremental de mediciones |
| [`01_transformar_silver.ipynb`](notebooks/silver/01_transformar_silver.ipynb) | Tipado, reglas de calidad y rechazos |
| [`02_merge_mediciones.ipynb`](notebooks/silver/02_merge_mediciones.ipynb) | Consolidación incremental y control de archivos |
| [`01_generar_gold.ipynb`](notebooks/gold/01_generar_gold.ipynb) | Métricas por vídeo, categoría y plataforma |
| [`tests/`](tests/) | Validaciones de calidad, versiones, MERGE y reconciliación Gold |
| [`tests/unit/`](tests/unit/) | 12 pruebas automatizadas con Spark local |
| [`requirements-tests.txt`](requirements-tests.txt) | Dependencias del entorno de pruebas |
| [`.github/workflows/ci.yml`](.github/workflows/ci.yml) | Workflow de Ruff y pytest |
| [`test_versiones.ipynb`](tests/test_versiones.ipynb) | Pruebas de reenvío, corrección y conflicto |
| [`scripts/generar_datos.py`](scripts/generar_datos.py) | Generación reproducible de la muestra |
| [`resources/lensdata_job.yml`](resources/lensdata_job.yml) | Definición del Job y trigger |
| [`dashboard/`](dashboard/) | Exportación del dashboard de Databricks |
| [`desarrollo.md`](desarrollo.md) | Desarrollo y evidencias de las ejecuciones |

## Ejecución y pruebas

1. Crear los esquemas y el volumen definidos en `config/bronze.json` en Databricks. Subir el catálogo de publicaciones y los CSV por lotes a las rutas de recepción. No subir `mediciones_recuperacion_error.csv` salvo durante la prueba de fallo.
2. Desde el repositorio, con la CLI de Databricks autenticada y el host de `databricks.yml` adaptado al workspace, ejecutar:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev lensdata_job
```

El Job ejecuta las cinco tareas de transformación y la validación Gold. También puede iniciarse por llegada de archivos; para una carga manual controlada, pausar temporalmente el trigger. Los demás notebooks de `tests/` se ejecutan por separado.

3. Importar el archivo `.lvdash.json` de [`dashboard/`](dashboard/) en Databricks, seleccionar un SQL warehouse con acceso a Gold y ejecutar los datasets.

### Pruebas locales

Con Java 17, Python 3.12 y `uv`, desde PowerShell en la raíz del proyecto:

```powershell
uv venv .venv-tests --python 3.12
uv pip install --python .venv-tests/Scripts/python.exe -r requirements-tests.txt
Remove-Item Env:SPARK_HOME -ErrorAction SilentlyContinue
.\.venv-tests\Scripts\python.exe -m ruff check scripts tests/unit
.\.venv-tests\Scripts\python.exe -m pytest tests/unit -v
```

El entorno de pruebas no necesita credenciales de Databricks. Se conservan los notebooks de integración para comprobar el pipeline en el workspace.

Consulta el [contrato de calidad](docs/calidad_datos.md), el [diseño técnico](docs/arquitectura.md) y la [propuesta](docs/propuesta.md).
