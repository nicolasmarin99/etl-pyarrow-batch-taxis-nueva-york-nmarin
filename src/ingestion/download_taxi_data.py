"""
Ingesta Batch: descarga de archivos Parquet de viajes de taxis de NY.

Este script:
  1. Descarga los archivos mensuales de Parquet desde la fuente de Duoc
  2. Los sube al bucket "raw" de Cloud Storage (capa Bronze del Data Lake)
  3. Registra cada operación con logs estructurados
  4. Maneja errores con reintentos exponenciales
  5. Evita duplicados verificando si el archivo ya existe en GCS

Uso:
    # Descargar un mes específico
    python -m src.ingestion.download_taxi_data --year 2022 --month 1

    # Descargar un rango completo
    python -m src.ingestion.download_taxi_data --year 2022 --month-from 1 --month-to 12

    # Forzar re-descarga aunque ya exista
    python -m src.ingestion.download_taxi_data --year 2022 --month 1 --force
"""
import argparse
import sys
import time
from pathlib import Path
from typing import Optional

import requests
from google.cloud import storage
from google.cloud.exceptions import NotFound

from src.utils.logger import get_logger
from src.utils.config_loader import (
    load_config,
    get_bucket_raw,
    get_source_base_url,
    get_env,
)


log = get_logger(__name__)


# ====================================================================
# FUNCIONES AUXILIARES
# ====================================================================

def build_source_url(year: int, month: int, base_url: str) -> str:
    """
    Construye la URL de descarga según el patrón de Duoc:
        https://bdbatchescuelait.duoc.cl/MM/YYYY

    Importante: el patrón es MES/AÑO (no AÑO/MES como podría parecer).
    """
    return f"{base_url}/{month:02d}/{year}"


def build_gcs_path(year: int, month: int, config: dict) -> str:
    """
    Construye la ruta dentro del bucket usando el patrón del config.yaml.
    Ej: yellow_tripdata/year=2022/month=01/yellow_tripdata_2022-01.parquet

    Esta convención de "particiones por carpetas" (year=YYYY/month=MM) es
    estándar en Big Data: BigQuery y otros motores la reconocen automáticamente.
    """
    pattern = config["gcs_paths"]["raw_pattern"]
    return pattern.format(year=year, month=month)


def file_exists_in_gcs(bucket_name: str, blob_path: str) -> bool:
    """Verifica si un archivo ya existe en el bucket. Útil para no duplicar."""
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_path)
    return blob.exists()


# ====================================================================
# DESCARGA CON REINTENTOS
# ====================================================================

def download_file(
    url: str,
    destination: Path,
    max_attempts: int = 3,
    backoff_seconds: int = 5,
    timeout: int = 300,
) -> bool:
    """
    Descarga un archivo desde una URL al disco local, con reintentos.

    Args:
        url: URL desde donde descargar
        destination: ruta local donde guardar
        max_attempts: cuántos intentos antes de rendirse
        backoff_seconds: espera entre intentos (se duplica cada vez)
        timeout: tiempo máximo de espera por la respuesta HTTP

    Returns:
        True si descargó exitosamente, False si fallaron todos los intentos.
    """
    destination.parent.mkdir(parents=True, exist_ok=True)

    for attempt in range(1, max_attempts + 1):
        try:
            log.info(f"Descargando (intento {attempt}/{max_attempts}): {url}")

            # stream=True descarga por trozos, ideal para archivos grandes
            response = requests.get(url, stream=True, timeout=timeout)
            response.raise_for_status()  # Lanza error si HTTP 4xx o 5xx

            # Tamaño total en bytes (si el servidor lo informa)
            total_size = int(response.headers.get("content-length", 0))

            bytes_written = 0
            with open(destination, "wb") as f:
                # Descargar en bloques de 8 KB
                for chunk in response.iter_content(chunk_size=8192):
                    if chunk:
                        f.write(chunk)
                        bytes_written += len(chunk)

            log.info(
                f"Descarga exitosa: {destination.name} "
                f"({bytes_written:,} bytes)"
            )
            return True

        except requests.exceptions.HTTPError as e:
            log.warning(f"Error HTTP en intento {attempt}: {e}")
            # Si fue 404, el archivo no existe — no reintentar
            if response.status_code == 404:
                log.error(f"Archivo no encontrado en la fuente: {url}")
                return False

        except requests.exceptions.RequestException as e:
            log.warning(f"Error de red en intento {attempt}: {e}")

        # Si no es el último intento, esperar antes del próximo
        if attempt < max_attempts:
            wait = backoff_seconds * (2 ** (attempt - 1))  # backoff exponencial
            log.info(f"Esperando {wait}s antes del próximo intento...")
            time.sleep(wait)

    log.error(f"Descarga falló después de {max_attempts} intentos: {url}")
    return False


# ====================================================================
# SUBIDA A GCS
# ====================================================================

def upload_to_gcs(local_path: Path, bucket_name: str, blob_path: str) -> bool:
    """
    Sube un archivo local al bucket de Cloud Storage.

    Args:
        local_path: ruta del archivo local
        bucket_name: nombre del bucket de destino
        blob_path: ruta dentro del bucket

    Returns:
        True si subió exitosamente.
    """
    try:
        log.info(f"Subiendo a gs://{bucket_name}/{blob_path}")
        client = storage.Client()
        bucket = client.bucket(bucket_name)
        blob = bucket.blob(blob_path)

        # upload_from_filename es eficiente: usa subida en bloques para
        # archivos grandes y maneja la conexión automáticamente
        blob.upload_from_filename(str(local_path))

        log.info(f"Subida exitosa: gs://{bucket_name}/{blob_path}")
        return True

    except Exception as e:
        log.error(f"Error subiendo a GCS: {e}", exc_info=True)
        return False


# ====================================================================
# PROCESO PRINCIPAL: UN MES
# ====================================================================

def ingest_month(year: int, month: int, force: bool = False) -> dict:
    """
    Ingesta de un mes: descarga + subida a GCS.

    Returns:
        Diccionario con métricas de la operación (para logs y trazabilidad):
        {
            "year": 2022,
            "month": 1,
            "status": "success" | "skipped" | "failed",
            "reason": "...",
            "elapsed_seconds": 12.3,
        }
    """
    start_time = time.time()
    config = load_config()
    bucket_name = get_bucket_raw()
    base_url = get_source_base_url()

    # 1) Construir URLs y rutas
    source_url = build_source_url(year, month, base_url)
    gcs_path = build_gcs_path(year, month, config)
    local_path = Path("data/raw") / f"yellow_tripdata_{year}-{month:02d}.parquet"

    log.info("=" * 60)
    log.info(f"INGESTA — Año {year}, Mes {month:02d}")
    log.info("=" * 60)

    # 2) Verificar si ya existe en GCS (control de duplicidad)
    if not force:
        if file_exists_in_gcs(bucket_name, gcs_path):
            log.info(
                f"El archivo ya existe en GCS: gs://{bucket_name}/{gcs_path}. "
                "Saltando (usa --force para re-descargar)."
            )
            return {
                "year": year,
                "month": month,
                "status": "skipped",
                "reason": "already_exists_in_gcs",
                "elapsed_seconds": round(time.time() - start_time, 2),
            }

    # 3) Descargar
    max_attempts = int(get_env("MAX_DOWNLOAD_RETRIES", "3"))
    timeout = int(get_env("DOWNLOAD_TIMEOUT_SECONDS", "300"))

    downloaded = download_file(
        url=source_url,
        destination=local_path,
        max_attempts=max_attempts,
        timeout=timeout,
    )
    if not downloaded:
        return {
            "year": year,
            "month": month,
            "status": "failed",
            "reason": "download_failed",
            "elapsed_seconds": round(time.time() - start_time, 2),
        }

    # 4) Subir a GCS
    uploaded = upload_to_gcs(local_path, bucket_name, gcs_path)
    if not uploaded:
        return {
            "year": year,
            "month": month,
            "status": "failed",
            "reason": "upload_failed",
            "elapsed_seconds": round(time.time() - start_time, 2),
        }

    # 5) Limpiar archivo local (opcional, ahorra disco)
    # local_path.unlink()  # comentado por ahora para inspección manual

    elapsed = round(time.time() - start_time, 2)
    log.info(f"INGESTA COMPLETADA — {year}-{month:02d} en {elapsed}s")
    return {
        "year": year,
        "month": month,
        "status": "success",
        "reason": None,
        "elapsed_seconds": elapsed,
    }


# ====================================================================
# CLI
# ====================================================================

def parse_args():
    parser = argparse.ArgumentParser(
        description="Ingesta batch de archivos Parquet de taxis de NY a GCS"
    )
    parser.add_argument("--year", type=int, required=True,
                        help="Año de los datos (2022-2024)")
    parser.add_argument("--month", type=int,
                        help="Mes específico (1-12)")
    parser.add_argument("--month-from", type=int,
                        help="Inicio del rango de meses (1-12)")
    parser.add_argument("--month-to", type=int,
                        help="Fin del rango de meses (1-12)")
    parser.add_argument("--force", action="store_true",
                        help="Re-descargar aunque el archivo ya exista en GCS")
    return parser.parse_args()


def main():
    args = parse_args()

    # Determinar lista de meses a procesar
    if args.month:
        months = [args.month]
    elif args.month_from and args.month_to:
        months = list(range(args.month_from, args.month_to + 1))
    else:
        log.error("Debes especificar --month O (--month-from y --month-to)")
        sys.exit(1)

    log.info(f"Iniciando ingesta — Año {args.year}, meses {months}")

    # Acumular resultados para reporte final
    results = []
    for month in months:
        result = ingest_month(args.year, month, force=args.force)
        results.append(result)

    # ===== Reporte final =====
    log.info("=" * 60)
    log.info("REPORTE FINAL DE INGESTA")
    log.info("=" * 60)
    success = [r for r in results if r["status"] == "success"]
    skipped = [r for r in results if r["status"] == "skipped"]
    failed = [r for r in results if r["status"] == "failed"]

    log.info(f"Total procesados: {len(results)}")
    log.info(f"  Exitosos: {len(success)}")
    log.info(f"  Saltados: {len(skipped)}")
    log.info(f"  Fallidos: {len(failed)}")

    if failed:
        log.warning("Meses fallidos:")
        for r in failed:
            log.warning(f"  - {r['year']}-{r['month']:02d}: {r['reason']}")
        sys.exit(1)


if __name__ == "__main__":
    main()
