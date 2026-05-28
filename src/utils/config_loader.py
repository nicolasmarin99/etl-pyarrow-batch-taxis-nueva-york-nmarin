"""
Cargador de configuración del proyecto.

Centraliza el acceso a:
  1. Variables de entorno (archivo .env)
  2. Configuración estática (archivo config/config.yaml)

Así, ningún otro módulo necesita saber DÓNDE viven las configuraciones,
solo las pide por nombre.
"""
import os
from pathlib import Path
import yaml
from dotenv import load_dotenv


# Raíz del proyecto (2 niveles arriba de este archivo)
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
CONFIG_FILE = PROJECT_ROOT / "config" / "config.yaml"
ENV_FILE = PROJECT_ROOT / ".env"

# Cargar variables del .env al entorno UNA SOLA VEZ al importar este módulo
load_dotenv(dotenv_path=ENV_FILE)


def load_config() -> dict:
    """Lee y devuelve el contenido del config.yaml como diccionario."""
    if not CONFIG_FILE.exists():
        raise FileNotFoundError(
            f"No se encontró el archivo de configuración: {CONFIG_FILE}"
        )
    with open(CONFIG_FILE, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def get_env(key: str, default: str = None, required: bool = False) -> str:
    """
    Obtiene una variable de entorno.

    Args:
        key: nombre de la variable
        default: valor a devolver si no existe
        required: si True, lanza un error cuando no existe y no hay default

    Returns:
        Valor de la variable como string
    """
    value = os.getenv(key, default)
    if required and value is None:
        raise ValueError(
            f"La variable de entorno '{key}' es obligatoria y no está definida. "
            f"Revisa tu archivo .env"
        )
    return value


# Atajos para las variables más usadas
def get_gcp_project() -> str:
    return get_env("GCP_PROJECT_ID", required=True)


def get_bucket_raw() -> str:
    return get_env("GCS_BUCKET_RAW", required=True)


def get_bucket_clean() -> str:
    return get_env("GCS_BUCKET_CLEAN", required=True)


def get_bq_dataset() -> str:
    return get_env("BQ_DATASET", required=True)


def get_source_base_url() -> str:
    return get_env("SOURCE_BASE_URL",
                   default="https://bdbatchescuelait.duoc.cl")
