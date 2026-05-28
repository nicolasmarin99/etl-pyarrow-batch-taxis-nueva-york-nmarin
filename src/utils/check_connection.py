"""
Script de verificación de conexión a GCP.

Comprueba que:
  1. Las variables de entorno estén bien cargadas
  2. Las credenciales sean válidas
  3. Podamos listar buckets de Cloud Storage
  4. Podamos listar datasets de BigQuery

Si todo pasa, estamos listos para ejecutar el pipeline real.

Uso:
    python -m src.utils.check_connection
"""
import sys

from src.utils.config_loader import (
    get_gcp_project,
    get_bucket_raw,
    get_bucket_clean,
    get_bq_dataset,
    get_env,
)
from src.utils.logger import get_logger

log = get_logger(__name__)


def check_env_variables():
    """Verifica que las variables clave estén definidas."""
    log.info("Paso 1/4 — Verificando variables de entorno...")

    try:
        project = get_gcp_project()
        bucket_raw = get_bucket_raw()
        bucket_clean = get_bucket_clean()
        dataset = get_bq_dataset()
        creds_path = get_env("GOOGLE_APPLICATION_CREDENTIALS", required=True)

        log.info(f"  GCP_PROJECT_ID = {project}")
        log.info(f"  GCS_BUCKET_RAW = {bucket_raw}")
        log.info(f"  GCS_BUCKET_CLEAN = {bucket_clean}")
        log.info(f"  BQ_DATASET = {dataset}")
        log.info(f"  GOOGLE_APPLICATION_CREDENTIALS = {creds_path}")
        log.info("  Variables OK")
        return True
    except ValueError as e:
        log.error(f"  Falta una variable: {e}")
        return False


def check_credentials_file():
    """Verifica que el archivo de credenciales exista."""
    log.info("Paso 2/4 — Verificando archivo de credenciales...")
    from pathlib import Path

    creds_path = Path(get_env("GOOGLE_APPLICATION_CREDENTIALS"))
    if not creds_path.exists():
        log.error(f"  No existe el archivo: {creds_path.resolve()}")
        return False

    size = creds_path.stat().st_size
    log.info(f"  Archivo encontrado ({size} bytes)")
    return True


def check_storage_access():
    """Intenta listar los buckets del proyecto."""
    log.info("Paso 3/4 — Verificando acceso a Cloud Storage...")
    try:
        from google.cloud import storage

        client = storage.Client(project=get_gcp_project())
        buckets = list(client.list_buckets())

        log.info(f"  Buckets accesibles: {len(buckets)}")
        for b in buckets:
            log.info(f"    - {b.name} (region: {b.location})")

        # Verificar que nuestros dos buckets esperados existan
        bucket_names = [b.name for b in buckets]
        expected = [get_bucket_raw(), get_bucket_clean()]
        for name in expected:
            if name in bucket_names:
                log.info(f"  Bucket esperado encontrado: {name}")
            else:
                log.warning(f"  Bucket esperado NO encontrado: {name}")
                return False

        return True
    except Exception as e:
        log.error(f"  Error: {e}", exc_info=True)
        return False


def check_bigquery_access():
    """Intenta listar los datasets del proyecto."""
    log.info("Paso 4/4 — Verificando acceso a BigQuery...")
    try:
        from google.cloud import bigquery

        client = bigquery.Client(project=get_gcp_project())
        datasets = list(client.list_datasets())

        log.info(f"  Datasets accesibles: {len(datasets)}")
        for d in datasets:
            log.info(f"    - {d.dataset_id} (project: {d.project})")

        # Verificar que nuestro dataset esperado exista
        dataset_ids = [d.dataset_id for d in datasets]
        expected = get_bq_dataset()
        if expected in dataset_ids:
            log.info(f"  Dataset esperado encontrado: {expected}")
            return True
        else:
            log.warning(f"  Dataset esperado NO encontrado: {expected}")
            return False
    except Exception as e:
        log.error(f"  Error: {e}", exc_info=True)
        return False


def main():
    log.info("=" * 60)
    log.info("VERIFICACIÓN DE CONEXIÓN A GCP")
    log.info("=" * 60)

    checks = [
        check_env_variables(),
        check_credentials_file(),
        check_storage_access(),
        check_bigquery_access(),
    ]

    log.info("=" * 60)
    if all(checks):
        log.info("TODO OK — Estás listo para ejecutar el pipeline.")
        sys.exit(0)
    else:
        log.error("HAY PROBLEMAS — Revisa los errores arriba.")
        sys.exit(1)


if __name__ == "__main__":
    main()
