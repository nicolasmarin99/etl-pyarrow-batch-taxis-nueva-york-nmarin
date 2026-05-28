# Estructura del repositorio

Este documento explica el "porqué" de la organización del proyecto.
Es información que puedes incluir en la sección 2.2 del informe
("Arquitectura de la solución — Capas o Fases").

## Visión general

El proyecto sigue una organización **por capas funcionales del ETL**,
no por tipo de archivo. Esto significa que los scripts se agrupan según
QUÉ hacen en el pipeline, no según CÓMO están escritos.

```
bigdata-taxis-ny/
│
├── src/                  ← Código fuente
│   ├── ingestion/        ← Capa 1: Extracción
│   ├── transformation/   ← Capa 2: Limpieza y transformación
│   ├── loading/          ← Capa 3: Carga al destino final
│   ├── validation/       ← Reglas y métricas de calidad
│   └── utils/            ← Logging, configuración, helpers
│
├── config/               ← Configuración (no código)
├── sql/                  ← Queries de BigQuery
├── notebooks/            ← Análisis exploratorio
├── data/                 ← Muestras locales (ignorado por Git)
├── logs/                 ← Logs de ejecución (ignorado por Git)
├── docs/                 ← Documentación e informe
└── tests/                ← Pruebas unitarias
```

## Por qué esta estructura

### Separación de responsabilidades

Cada módulo de `src/` tiene UNA sola responsabilidad:

| Módulo | Responsabilidad | Ejemplo |
| :--- | :--- | :--- |
| `ingestion/` | Mover datos desde la fuente externa a nuestro Data Lake | Descargar Parquet desde Duoc y subir a GCS |
| `transformation/` | Aplicar reglas de limpieza y normalización | Eliminar viajes con tarifa < 0 |
| `loading/` | Cargar datos limpios al Data Warehouse | Insertar en tabla particionada de BigQuery |
| `validation/` | Calcular métricas de calidad | Contar nulos, validar rangos |
| `utils/` | Funcionalidad compartida | Logger, lector de configuración |

Esto facilita:
- **Debugging**: si falla la limpieza, sabes exactamente qué carpeta revisar.
- **Reusabilidad**: el módulo de logging lo usan todos los scripts.
- **Testing**: puedes probar cada capa por separado.

### Configuración separada del código

Los valores que cambian entre entornos (nombres de bucket, dataset,
credenciales) viven en `config/config.yaml` y `.env`, **nunca**
hardcodeados en el código. Esto permite:
- Pasar de un proyecto GCP de desarrollo a uno de producción cambiando
  solo el `.env`.
- Subir el código a un repositorio público sin exponer credenciales.

### Datos NO viven en el repositorio

La carpeta `data/` está en `.gitignore` casi por completo. Los datos
reales (Parquet grandes) viven en Cloud Storage. En el repo solo dejamos:
- `data/samples/` — un subconjunto pequeño para pruebas locales.
- `.gitkeep` — para que Git no borre las carpetas vacías.

Esto es estándar en proyectos de Big Data: el repositorio contiene
**código**, no **datos**.

### Logs versionados pero no commiteados

`logs/` se crea automáticamente al ejecutar cualquier script, pero su
contenido se ignora. Solo está la carpeta vacía con un `.gitkeep`.
Cada ejecución genera un archivo `pipeline_YYYY-MM-DD.log` que sirve
para auditar.

## Convenciones de nombres

- **Módulos Python**: `snake_case.py` (ej. `download_taxi_data.py`)
- **Funciones**: `snake_case()`
- **Constantes**: `MAYUSCULAS_CON_GUIONES`
- **Documentación**: Markdown con prefijo numérico
  (`01_arquitectura.md`, `02_etl_batch.md`) para que se ordenen visualmente.

## Próximos pasos

A medida que avancemos en la Parcial II, se irán llenando:
- `src/transformation/` con scripts de limpieza
- `src/loading/` con la carga a BigQuery
- `sql/` con queries de KPIs
- `notebooks/` con análisis exploratorio inicial
