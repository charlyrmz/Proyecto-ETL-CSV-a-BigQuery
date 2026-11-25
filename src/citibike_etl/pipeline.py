"""
Punto de entrada del pipeline ETL completo.

Uso:
    python -m citibike_etl.pipeline data/raw/202602-citibike-tripdata_1.csv data/raw/202602-citibike-tripdata_2.csv

Esto es deliberadamente un script simple, sin orquestador. La idea es
que primero quede solido y probado; Airflow se incorporara en una
siguiente iteracion del proyecto para programar y monitorear estas
mismas funciones, no para reemplazarlas.
"""

from __future__ import annotations

import argparse
import logging
import sys

from dotenv import load_dotenv

from citibike_etl.config import BigQueryConfig
from citibike_etl.extract import extract_many, parse_source_month
from citibike_etl.load import load_to_bigquery
from citibike_etl.transform import clean_trips

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def run_pipeline(csv_paths: list[str]) -> None:
    # Se valida antes de leer nada: si falta un archivo del mes, fallamos en
    # segundos y no despues de procesar un millon de filas.
    source_month = parse_source_month(csv_paths)

    logger.info("Iniciando extraccion desde %s", ", ".join(csv_paths))
    raw_df = extract_many(csv_paths)
    logger.info("Filas extraidas: %s", len(raw_df))

    logger.info("Iniciando transformacion")
    clean_df = clean_trips(raw_df)
    logger.info("Filas tras limpieza: %s (se descartaron %s)", len(clean_df), len(raw_df) - len(clean_df))

    logger.info("Iniciando carga a BigQuery")
    config = BigQueryConfig.from_env()
    load_to_bigquery(clean_df, config, source_month)
    logger.info("Carga completada en %s (particion %s)", config.full_table_id, source_month)


def main() -> None:
    # Lee el archivo .env (si existe) y lo vuelca a variables de entorno.
    # Se hace aqui, en el punto de entrada, y no al importar config.py:
    # asi los tests nunca leen tu .env real por accidente. Las variables
    # que ya existan en el entorno (por ejemplo en CI) tienen prioridad.
    load_dotenv()

    parser = argparse.ArgumentParser(description="Pipeline ETL de Citi Bike: CSV a BigQuery")
    parser.add_argument(
        "csv_paths",
        nargs="+",
        help="Ruta(s) a los CSV crudos de Citi Bike de un mismo mes (un mes puede venir partido en varios archivos)",
    )
    args = parser.parse_args()

    run_pipeline(args.csv_paths)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logger.exception("El pipeline fallo")
        sys.exit(1)
