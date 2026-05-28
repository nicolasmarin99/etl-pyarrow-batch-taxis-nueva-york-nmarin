"""
Pipeline de limpieza batch.

Descarga Parquet crudos desde GCS raw -> limpia con PyArrow -> sube a GCS clean.

Uso:
    # Un mes
    python -m src.transformation.clean_taxi_data --year 2022 --month 1

    # Rango
    python -m src.transformation.clean_taxi_data --year 2022 --month-from 1 --month-to 12

    # Todo el dataset (28 meses)
    python -m src.transformation.clean_taxi_data --all

    # Forzar reprocesado aunque ya exista limpio
    python -m src.transformation.clean_taxi_data --year 2022 --month 1 --force
"""
import argparse
import json
import sys
import time
from pathlib import Path

from google.cloud import storage

from src.transformation.transforms import clean_parquet_file
from src.utils.config_loader import (
    get_bucket_raw,
    get_bucket_clean,
    get_gcp_project,
)
from src.utils.logger import get_logger

log = get_logger(__name__)


def gcs_path_raw(year: int, month: int) -> str:
    return f"yellow_tripdata/year={year}/month={month:02d}/yellow_tripdata_{year}-{month:02d}.parquet"


def gcs_path_clean(year: int, month: int) -> str:
    return f"yellow_tripdata/year={year}/month={month:02d}/yellow_tripdata_clean_{year}-{month:02d}.parquet"


def file_exists_in_gcs(bucket_name: str, blob_path: str) -> bool:
    client = storage.Client()
    return client.bucket(bucket_name).blob(blob_path).exists()


def download_from_gcs(bucket_name: str, blob_path: str, local_path: Path):
    local_path.parent.mkdir(parents=True, exist_ok=True)
    client = storage.Client()
    client.bucket(bucket_name).blob(blob_path).download_to_filename(local_path)


def upload_to_gcs(local_path: Path, bucket_name: str, blob_path: str):
    client = storage.Client()
    client.bucket(bucket_name).blob(blob_path).upload_from_filename(str(local_path))


def process_month(year: int, month: int, force: bool = False) -> dict:
    """Procesa un mes completo: descarga raw -> limpia -> sube clean."""
    start = time.time()
    bucket_raw = get_bucket_raw()
    bucket_clean = get_bucket_clean()
    raw_blob = gcs_path_raw(year, month)
    clean_blob = gcs_path_clean(year, month)

    log.info(f"==== {year}-{month:02d} ====")

    # Skip si ya existe limpio
    if not force and file_exists_in_gcs(bucket_clean, clean_blob):
        log.info(f"  Skip: ya existe gs://{bucket_clean}/{clean_blob}")
        return {"year": year, "month": month, "status": "skipped",
                "elapsed_s": round(time.time() - start, 2)}

    # Verificar que raw existe
    if not file_exists_in_gcs(bucket_raw, raw_blob):
        log.error(f"  No existe raw: gs://{bucket_raw}/{raw_blob}")
        return {"year": year, "month": month, "status": "no_source",
                "elapsed_s": round(time.time() - start, 2)}

    # 1. Descargar raw
    raw_local = Path("data/raw") / f"yellow_tripdata_{year}-{month:02d}.parquet"
    log.info(f"  Descargando raw...")
    download_from_gcs(bucket_raw, raw_blob, raw_local)
    log.info(f"  Raw OK: {raw_local.stat().st_size / 1024 / 1024:.1f} MB")

    # 2. Limpiar
    clean_local = Path("data/clean") / f"yellow_tripdata_clean_{year}-{month:02d}.parquet"
    log.info(f"  Limpiando...")
    try:
        metrics = clean_parquet_file(raw_local, clean_local, year, month)
    except Exception as e:
        log.error(f"  Error limpieza: {e}", exc_info=True)
        return {"year": year, "month": month, "status": "clean_failed",
                "error": str(e), "elapsed_s": round(time.time() - start, 2)}

    log.info(f"  Input: {metrics['input_rows']:,} -> Output: {metrics['output_rows']:,} "
             f"(drop {metrics['drop_rate_pct']}%)")

    # 3. Subir clean
    log.info(f"  Subiendo clean...")
    upload_to_gcs(clean_local, bucket_clean, clean_blob)
    log.info(f"  Clean OK: gs://{bucket_clean}/{clean_blob}")

    # 4. Limpiar local
    raw_local.unlink(missing_ok=True)
    clean_local.unlink(missing_ok=True)

    return {
        "year": year, "month": month, "status": "success",
        "elapsed_s": round(time.time() - start, 2),
        **metrics
    }


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument("--year", type=int)
    p.add_argument("--month", type=int)
    p.add_argument("--month-from", type=int)
    p.add_argument("--month-to", type=int)
    p.add_argument("--all", action="store_true",
                   help="Procesar todo el dataset (2022-01 a 2024-04)")
    p.add_argument("--force", action="store_true")
    return p.parse_args()


def main():
    args = parse_args()

    # Determinar lista (año, mes)
    if args.all:
        targets = [(2022, m) for m in range(1, 13)] \
                + [(2023, m) for m in range(1, 13)] \
                + [(2024, m) for m in range(1, 5)]
    elif args.year and args.month:
        targets = [(args.year, args.month)]
    elif args.year and args.month_from and args.month_to:
        targets = [(args.year, m) for m in range(args.month_from, args.month_to + 1)]
    else:
        log.error("Especifica --all, o --year + --month, o --year + --month-from + --month-to")
        sys.exit(1)

    log.info(f"Procesando {len(targets)} meses")

    results = []
    for year, month in targets:
        try:
            r = process_month(year, month, force=args.force)
            results.append(r)
        except Exception as e:
            log.error(f"  Error inesperado {year}-{month}: {e}", exc_info=True)
            results.append({"year": year, "month": month,
                            "status": "exception", "error": str(e)})

    # Reporte final
    log.info("=" * 60)
    log.info("REPORTE FINAL")
    log.info("=" * 60)
    success = [r for r in results if r["status"] == "success"]
    skipped = [r for r in results if r["status"] == "skipped"]
    failed = [r for r in results if r["status"] not in ("success", "skipped")]

    log.info(f"Total: {len(results)} | OK: {len(success)} | "
             f"Skip: {len(skipped)} | Fail: {len(failed)}")

    if success:
        total_in = sum(r.get("input_rows", 0) for r in success)
        total_out = sum(r.get("output_rows", 0) for r in success)
        drop_pct = round((total_in - total_out) / total_in * 100, 4) if total_in else 0
        log.info(f"Filas: {total_in:,} -> {total_out:,} (drop {drop_pct}%)")

    if failed:
        log.warning("Fallidos:")
        for r in failed:
            log.warning(f"  {r['year']}-{r['month']:02d}: {r['status']}")

    # Guardar reporte JSON para informe
    report_file = Path("logs") / f"clean_report_{int(time.time())}.json"
    report_file.parent.mkdir(exist_ok=True)
    with open(report_file, "w") as f:
        json.dump(results, f, indent=2, default=str)
    log.info(f"Reporte guardado: {report_file}")


if __name__ == "__main__":
    main()
