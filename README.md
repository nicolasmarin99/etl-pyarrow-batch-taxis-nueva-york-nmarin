# Plataforma de Datos — Taxis Amarillos de Nueva York

Proyecto semestral de la asignatura **AVY1101 Big Data**. Plataforma de datos para
procesar, almacenar y analizar el histórico de viajes de los taxis amarillos
de la ciudad de Nueva York (TLC NYC Trip Record Data) en modalidad **batch**,
con un módulo adicional de **streaming** para la simulación de subastas de
componentes electrónicos.

## Arquitectura

El proyecto implementa una **arquitectura Lambda** sobre Google Cloud Platform,
con dos rutas de procesamiento (batch y streaming) que confluyen en BigQuery y
se visualizan en un dashboard único de Looker Studio.

```
Fuente Batch  → Cloud Storage (raw)  ┐
                                     ├─→ Cloud Storage (clean) → BigQuery → Looker Studio
Fuente Stream → Pub/Sub              ┘
```

Detalle completo en `docs/01_arquitectura.md`.

## Stack tecnológico

| Capa | Herramienta |
| :--- | :--- |
| Lenguaje | Python 3.11+ |
| Ingesta batch | `requests`, `google-cloud-storage` |
| Transformación | PyArrow (v1) → Apache Beam (v2) |
| Procesamiento cloud | Cloud Dataflow |
| Almacenamiento | Cloud Storage + BigQuery |
| Streaming | Cloud Pub/Sub |
| Visualización | Looker Studio |
| Orquestación | Cloud Composer (opcional) |

## Estructura del repositorio

```
.
├── src/                  # Código fuente del pipeline
│   ├── ingestion/        # Descarga desde fuentes externas a Cloud Storage
│   ├── transformation/   # Limpieza, normalización, validación
│   ├── loading/          # Carga a BigQuery
│   ├── validation/       # Reglas y métricas de calidad
│   └── utils/            # Logging, configuración, helpers
├── config/               # Archivos de configuración (YAML)
├── sql/                  # Queries de KPIs y validación en BigQuery
├── notebooks/            # Análisis exploratorio (Jupyter)
├── data/                 # Muestras locales (NO datos reales)
├── logs/                 # Logs de ejecución
├── docs/                 # Documentación técnica e informes
└── tests/                # Pruebas unitarias
```

## Cómo correr el proyecto

### Requisitos

- Python 3.11 o superior
- Cuenta de Google Cloud con créditos
- `gcloud` CLI autenticado
- Las APIs de GCS, BigQuery y Dataflow habilitadas

### Instalación

```bash
# 1) Clonar el repositorio
git clone <url-del-repo>
cd bigdata-taxis-ny

# 2) Crear entorno virtual
python -m venv .venv
source .venv/bin/activate     # Linux/Mac
# .venv\Scripts\activate      # Windows

# 3) Instalar dependencias
pip install -r requirements.txt

# 4) Copiar plantilla de variables y completarla
cp .env.example .env
# (luego editar .env con tus valores reales)
```

### Ejecución

```bash
# Paso 1: descargar archivos Parquet a Cloud Storage
python -m src.ingestion.download_taxi_data --year 2022 --month 1

# Paso 2: transformar y limpiar
python -m src.transformation.clean_taxi_data --year 2022 --month 1

# Paso 3: cargar a BigQuery
python -m src.loading.load_to_bigquery --year 2022 --month 1
```

## Documentación

- `docs/01_arquitectura.md` — Diseño de arquitectura (Capítulo I del informe)
- `docs/02_etl_batch.md` — Proceso ETL batch (Capítulo II del informe)
- `docs/03_etl_streaming.md` — Proceso streaming (Capítulo III, próximamente)

## Autor

Nicolás Marín — SOLUDATA  
Asignatura AVY1101 Big Data — DuocUC, 2026
