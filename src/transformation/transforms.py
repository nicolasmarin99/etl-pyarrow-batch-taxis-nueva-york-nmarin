"""
Lógica de limpieza con PyArrow.
 
Toma un archivo Parquet crudo y devuelve un Parquet limpio con:
  - Schema unificado (resuelve schema drift)
  - Filas inválidas eliminadas
  - Columnas derivadas calculadas
  - Métricas de calidad reportadas
 
Funciones puras: reciben datos, devuelven datos. Fácil de testear.
"""
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc
from datetime import datetime
from pathlib import Path
from typing import Dict
 
from src.transformation.schema import CLEAN_SCHEMA
 
 
# Reglas de calidad (justificadas en el EDA)
MIN_FARE = 0.01
MAX_FARE = 1000.0
MIN_DISTANCE = 0.01
MAX_DISTANCE = 200.0
MIN_PASSENGERS = 1
MAX_PASSENGERS = 8
MAX_DURATION_MIN = 24 * 60  # 24h
 
 
def cast_to_unified_schema(table: pa.Table, year: int, month: int) -> pa.Table:
    """
    Castea cada columna del archivo crudo al tipo del schema unificado.
    Tolera columnas faltantes (ej. airport_fee no existe en 2022) llenando null.
    """
    cols = {}
    raw_cols = {f.name.lower(): f.name for f in table.schema}
 
    # Mapa: nombre normalizado -> tipo destino
    targets = {
        "vendorid": ("VendorID", pa.int32()),
        "pulocationid": ("PULocationID", pa.int32()),
        "dolocationid": ("DOLocationID", pa.int32()),
        "tpep_pickup_datetime": ("tpep_pickup_datetime", pa.timestamp("us")),
        "tpep_dropoff_datetime": ("tpep_dropoff_datetime", pa.timestamp("us")),
        "passenger_count": ("passenger_count", pa.int32()),
        "trip_distance": ("trip_distance", pa.float64()),
        "ratecodeid": ("RatecodeID", pa.int32()),
        "store_and_fwd_flag": ("store_and_fwd_flag", pa.string()),
        "payment_type": ("payment_type", pa.int32()),
        "fare_amount": ("fare_amount", pa.float64()),
        "extra": ("extra", pa.float64()),
        "mta_tax": ("mta_tax", pa.float64()),
        "tip_amount": ("tip_amount", pa.float64()),
        "tolls_amount": ("tolls_amount", pa.float64()),
        "improvement_surcharge": ("improvement_surcharge", pa.float64()),
        "total_amount": ("total_amount", pa.float64()),
        "congestion_surcharge": ("congestion_surcharge", pa.float64()),
        "airport_fee": ("airport_fee", pa.float64()),
    }
 
    n = table.num_rows
    for norm_name, (out_name, dtype) in targets.items():
        if norm_name in raw_cols:
            col = table.column(raw_cols[norm_name])
            try:
                cols[out_name] = col.cast(dtype, safe=False)
            except Exception:
                # Si falla cast directo, intenta vía float
                cols[out_name] = col.cast(pa.float64(), safe=False).cast(dtype, safe=False)
        else:
            # Columna no existe en este archivo -> llenar con null
            cols[out_name] = pa.nulls(n, type=dtype)
 
    return pa.table(cols)
 
 
def add_derived_columns(table: pa.Table, year: int, month: int) -> pa.Table:
    """
    Agrega columnas derivadas a partir de las existentes.
    """
    pickup = table["tpep_pickup_datetime"]
    dropoff = table["tpep_dropoff_datetime"]
 
    pickup_date = pc.cast(pickup, pa.date32())
    pickup_hour = pc.hour(pickup).cast(pa.int32())
    pickup_dow = pc.day_of_week(pickup, count_from_zero=False).cast(pa.int32())
 
    diff_us = pc.subtract(
        pc.cast(dropoff, pa.int64()),
        pc.cast(pickup, pa.int64())
    )
    duration_min = pc.divide(pc.cast(diff_us, pa.float64()), 60_000_000.0)
 
    n = table.num_rows
    year_col = pa.array([year] * n, type=pa.int32())
    month_col = pa.array([month] * n, type=pa.int32())
 
    return table.append_column("pickup_date", pickup_date) \
                .append_column("pickup_hour", pickup_hour) \
                .append_column("pickup_day_of_week", pickup_dow) \
                .append_column("trip_duration_min", duration_min) \
                .append_column("year", year_col) \
                .append_column("month", month_col)
 
 
def impute_passenger_count(table: pa.Table) -> pa.Table:
    """Imputa nulls en passenger_count con 1 (caso más común)."""
    pc_col = table["passenger_count"]
    pc_filled = pc.coalesce(pc_col, pa.scalar(1, type=pa.int32())).cast(pa.int32())
    return table.set_column(
        table.schema.get_field_index("passenger_count"),
        "passenger_count",
        pc_filled
    )
 
 
def apply_quality_filters(table: pa.Table, year: int, month: int) -> tuple[pa.Table, Dict[str, int]]:
    """
    Aplica filtros de calidad y devuelve tabla filtrada + métricas.
    Imputación de passenger_count se hace antes de filtrar.
    """
    metrics = {"input_rows": table.num_rows}
 
    # 0. Imputar passenger_count null -> 1 (antes de filtrar)
    table = impute_passenger_count(table)
 
    # 1. Eliminar nulos en columnas críticas
    critical = ["tpep_pickup_datetime", "tpep_dropoff_datetime",
                "fare_amount", "trip_distance", "PULocationID", "DOLocationID"]
    mask = pc.is_valid(table[critical[0]])
    for c in critical[1:]:
        mask = pc.and_(mask, pc.is_valid(table[c]))
    table = table.filter(mask)
    metrics["after_null_filter"] = table.num_rows
 
    # 2. Tarifa en rango
    mask = pc.and_(
        pc.greater(table["fare_amount"], MIN_FARE),
        pc.less(table["fare_amount"], MAX_FARE)
    )
    table = table.filter(mask)
    metrics["after_fare_filter"] = table.num_rows
 
    # 3. Distancia en rango
    mask = pc.and_(
        pc.greater(table["trip_distance"], MIN_DISTANCE),
        pc.less(table["trip_distance"], MAX_DISTANCE)
    )
    table = table.filter(mask)
    metrics["after_distance_filter"] = table.num_rows
 
    # 4. Pasajeros en rango
    mask = pc.and_(
        pc.greater_equal(table["passenger_count"], MIN_PASSENGERS),
        pc.less_equal(table["passenger_count"], MAX_PASSENGERS)
    )
    table = table.filter(mask)
    metrics["after_passenger_filter"] = table.num_rows
 
    # 5. Dropoff > pickup
    mask = pc.greater(table["tpep_dropoff_datetime"], table["tpep_pickup_datetime"])
    table = table.filter(mask)
    metrics["after_time_order_filter"] = table.num_rows
 
    # 6. Fecha pickup dentro del mes del archivo
    year_start = datetime(year, month, 1)
    if month == 12:
        year_end = datetime(year + 1, 1, 1)
    else:
        year_end = datetime(year, month + 1, 1)
    mask = pc.and_(
        pc.greater_equal(table["tpep_pickup_datetime"], pa.scalar(year_start)),
        pc.less(table["tpep_pickup_datetime"], pa.scalar(year_end))
    )
    table = table.filter(mask)
    metrics["after_date_range_filter"] = table.num_rows
 
    # 7. Duración razonable
    mask = pc.less_equal(table["trip_duration_min"], MAX_DURATION_MIN)
    table = table.filter(mask)
    metrics["after_duration_filter"] = table.num_rows
 
    metrics["output_rows"] = table.num_rows
    metrics["rows_dropped"] = metrics["input_rows"] - metrics["output_rows"]
    metrics["drop_rate_pct"] = round(
        metrics["rows_dropped"] / metrics["input_rows"] * 100, 4
    ) if metrics["input_rows"] > 0 else 0.0
 
    return table, metrics
 
 
def clean_parquet_file(input_path: Path, output_path: Path,
                       year: int, month: int) -> Dict[str, int]:
    """
    Pipeline completo de limpieza para UN archivo Parquet.
    """
    # 1. Leer
    table = pq.read_table(input_path)
 
    # 2. Castear a schema unificado
    table = cast_to_unified_schema(table, year, month)
 
    # 3. Agregar columnas derivadas
    table = add_derived_columns(table, year, month)
 
    # 4. Aplicar filtros de calidad (incluye imputación)
    table, metrics = apply_quality_filters(table, year, month)
 
    # 5. Reordenar columnas según schema
    table = table.select([f.name for f in CLEAN_SCHEMA])
 
    # 6. Escribir
    output_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, output_path, compression="snappy")
 
    return metrics