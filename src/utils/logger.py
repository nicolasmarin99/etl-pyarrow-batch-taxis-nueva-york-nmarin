"""
Sistema de logging del proyecto.

Centraliza la configuración de logs para que TODOS los módulos
escriban con el mismo formato, tanto a consola como a archivo.

Uso típico:
    from src.utils.logger import get_logger
    log = get_logger(__name__)
    log.info("Iniciando proceso de ingesta")
    log.error("Error al descargar archivo", exc_info=True)
"""
import logging
import sys
from pathlib import Path
from datetime import datetime
import os


# Carpeta donde se guardan los archivos de log
LOGS_DIR = Path(__file__).resolve().parent.parent.parent / "logs"
LOGS_DIR.mkdir(parents=True, exist_ok=True)


def get_logger(name: str, level: str = None) -> logging.Logger:
    """
    Devuelve un logger configurado.

    Cada logger escribe simultáneamente:
      1. A la consola (stdout) — para ver mientras se ejecuta
      2. A un archivo dentro de logs/ — para trazabilidad post-mortem

    Args:
        name: identificador del logger, normalmente __name__ del módulo
              que lo llama.
        level: nivel mínimo de log (DEBUG, INFO, WARNING, ERROR).
               Si no se especifica, se toma de la variable LOG_LEVEL
               del entorno, o INFO por defecto.

    Returns:
        Logger configurado y listo para usar.
    """
    # Determinar nivel: parámetro > variable de entorno > default
    if level is None:
        level = os.getenv("LOG_LEVEL", "INFO").upper()

    logger = logging.getLogger(name)

    # Si el logger ya tiene handlers, no los duplicamos.
    # Esto pasa cuando get_logger() se llama varias veces para el mismo módulo.
    if logger.handlers:
        return logger

    logger.setLevel(level)

    # Formato uniforme para todos los logs
    # Ejemplo: 2026-05-26 14:32:01 [INFO] src.ingestion.download - Mensaje
    formatter = logging.Formatter(
        fmt="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # Handler 1: consola
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    # Handler 2: archivo (uno por día de ejecución)
    today = datetime.now().strftime("%Y-%m-%d")
    log_file = LOGS_DIR / f"pipeline_{today}.log"
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    return logger
