"""
Punto de entrada del pipeline ETL completo.

Uso:
    python -m citibike_etl.pipeline data/raw/202505-citibike-tripdata.csv

Esto es deliberadamente un script simple, sin orquestador. La idea es
que primero quede solido y probado; Airflow se incorporara en una
siguiente iteracion del proyecto para programar y monitorear estas
mismas funciones, no para reemplazarlas.
"""

from __future__ import annotations

import argparse
import logging
import sys

from citibike_etl.config import BigQueryConfig
from citibike_etl.extract import extract_trips
from citibike_etl.load import load_to_bigquery
from citibike_etl.transform import clean_trips

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


def run_pipeline(csv_path: str) -> None:
    logger.info("Iniciando extraccion desde %s", csv_path)
    raw_df = extract_trips(csv_path)
    logger.info("Filas extraidas: %s", len(raw_df))

    logger.info("Iniciando transformacion")
    clean_df = clean_trips(raw_df)
    logger.info("Filas tras limpieza: %s (se descartaron %s)", len(clean_df), len(raw_df) - len(clean_df))

    logger.info("Iniciando carga a BigQuery")
    config = BigQueryConfig.from_env()
    load_to_bigquery(clean_df, config)
    logger.info("Carga completada en %s", config.full_table_id)


def main() -> None:
    parser = argparse.ArgumentParser(description="Pipeline ETL de Citi Bike: CSV a BigQuery")
    parser.add_argument("csv_path", help="Ruta al CSV crudo de Citi Bike")
    args = parser.parse_args()

    run_pipeline(args.csv_path)


if __name__ == "__main__":
    try:
        main()
    except Exception:
        logger.exception("El pipeline fallo")
        sys.exit(1)
