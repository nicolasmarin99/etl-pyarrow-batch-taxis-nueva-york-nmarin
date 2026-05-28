"""
Schema unificado para los datos limpios.

Resuelve el problema de Schema Drift de NYC TLC: cada archivo
mensual puede tener tipos distintos para la misma columna (INT vs FLOAT,
INT32 vs INT64). Aquí forzamos un schema único en la salida.

Este schema lo usan:
  - PyArrow al escribir Parquet limpio
  - BigQuery al leer los Parquet limpios desde GCS
"""
import pyarrow as pa


# Schema PyArrow para escribir Parquet limpio
CLEAN_SCHEMA = pa.schema([
    # Identificadores
    pa.field("VendorID", pa.int32()),
    pa.field("PULocationID", pa.int32()),
    pa.field("DOLocationID", pa.int32()),

    # Fechas
    pa.field("tpep_pickup_datetime", pa.timestamp("us")),
    pa.field("tpep_dropoff_datetime", pa.timestamp("us")),

    # Métricas viaje
    pa.field("passenger_count", pa.int32()),
    pa.field("trip_distance", pa.float64()),
    pa.field("RatecodeID", pa.int32()),
    pa.field("store_and_fwd_flag", pa.string()),
    pa.field("payment_type", pa.int32()),

    # Montos
    pa.field("fare_amount", pa.float64()),
    pa.field("extra", pa.float64()),
    pa.field("mta_tax", pa.float64()),
    pa.field("tip_amount", pa.float64()),
    pa.field("tolls_amount", pa.float64()),
    pa.field("improvement_surcharge", pa.float64()),
    pa.field("total_amount", pa.float64()),
    pa.field("congestion_surcharge", pa.float64()),
    pa.field("airport_fee", pa.float64()),

    # Columnas derivadas (las calculamos durante limpieza)
    pa.field("pickup_date", pa.date32()),
    pa.field("pickup_hour", pa.int32()),
    pa.field("pickup_day_of_week", pa.int32()),  # 1=lunes...7=domingo
    pa.field("trip_duration_min", pa.float64()),
    pa.field("year", pa.int32()),
    pa.field("month", pa.int32()),
])


# Schema BigQuery equivalente (string para usar con bq load)
BQ_SCHEMA = [
    {"name": "VendorID", "type": "INTEGER"},
    {"name": "PULocationID", "type": "INTEGER"},
    {"name": "DOLocationID", "type": "INTEGER"},
    {"name": "tpep_pickup_datetime", "type": "TIMESTAMP"},
    {"name": "tpep_dropoff_datetime", "type": "TIMESTAMP"},
    {"name": "passenger_count", "type": "INTEGER"},
    {"name": "trip_distance", "type": "FLOAT"},
    {"name": "RatecodeID", "type": "INTEGER"},
    {"name": "store_and_fwd_flag", "type": "STRING"},
    {"name": "payment_type", "type": "INTEGER"},
    {"name": "fare_amount", "type": "FLOAT"},
    {"name": "extra", "type": "FLOAT"},
    {"name": "mta_tax", "type": "FLOAT"},
    {"name": "tip_amount", "type": "FLOAT"},
    {"name": "tolls_amount", "type": "FLOAT"},
    {"name": "improvement_surcharge", "type": "FLOAT"},
    {"name": "total_amount", "type": "FLOAT"},
    {"name": "congestion_surcharge", "type": "FLOAT"},
    {"name": "airport_fee", "type": "FLOAT"},
    {"name": "pickup_date", "type": "DATE"},
    {"name": "pickup_hour", "type": "INTEGER"},
    {"name": "pickup_day_of_week", "type": "INTEGER"},
    {"name": "trip_duration_min", "type": "FLOAT"},
    {"name": "year", "type": "INTEGER"},
    {"name": "month", "type": "INTEGER"},
]
