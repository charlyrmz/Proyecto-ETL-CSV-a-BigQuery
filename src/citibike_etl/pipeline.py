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

import pandas as pd
from dotenv import load_dotenv
from google.cloud import bigquery

from citibike_etl.config import BigQueryConfig
from citibike_etl.extract import extract_trips, parse_source_month
from citibike_etl.load import load_to_bigquery
from citibike_etl.transform import (
    check_parse_rate,
    check_source_month,
    clean_file,
    drop_duplicate_rides,
)

logger = logging.getLogger(__name__)


def extract_and_clean(csv_paths: list[str]) -> pd.DataFrame:
    """
    Lee y limpia los CSV de un mes de uno en uno, y une el resultado.

    Leer todos los CSV juntos y limpiarlos despues obliga a tener el mes
    completo en crudo en memoria: con un mes de verano (junio de 2026,
    5.4 millones de filas) el pico fue de 5.0 GB. Limpiando archivo por
    archivo, lo crudo nunca pasa de un archivo (maximo un millon de filas)
    y el pico bajo a 3.6 GB (ver README, "Memoria").

    Lo que depende del mes completo se hace al final, sobre la suma:
    - el umbral de horas ilegibles (check_parse_rate), para que un ultimo
      archivo chico no detenga el mes por unas cuantas filas;
    - la deduplicacion de ride_id: clean_file ya la hace dentro de cada
      archivo, pero un viaje podria venir en dos archivos del mismo mes.
    """
    if not csv_paths:
        raise ValueError("Se necesita al menos un archivo CSV.")

    parts = []
    total_rows = 0
    unparseable = 0
    for path in csv_paths:
        raw = extract_trips(path)
        logger.info("Filas extraidas de %s: %s", path, len(raw))
        total_rows += len(raw)
        clean, file_unparseable = clean_file(raw)
        parts.append(clean)
        unparseable += file_unparseable
        # Sin este del, el archivo anterior seguiria en memoria mientras se lee el siguiente.
        del raw, clean

    check_parse_rate(unparseable, total_rows)

    df = pd.concat(parts, ignore_index=True)
    del parts
    before = len(df)
    df = drop_duplicate_rides(df)
    logger.info("Descartadas por ride_id repetido entre archivos: %s", before - len(df))
    logger.info(
        "Mes completo: %s filas extraidas, %s limpias, %s descartadas, %s horas ilegibles",
        total_rows, len(df), total_rows - len(df), unparseable,
    )
    return df


def run_pipeline(csv_paths: list[str], client: bigquery.Client | None = None) -> None:
    """
    Corre el ETL de un mes completo: extrae, limpia, valida y carga.

    client se pasa tal cual a load_to_bigquery: desde la linea de comandos
    se omite; un orquestador como Airflow pasa el suyo.
    """
    # Se valida antes de leer nada: si falta un archivo del mes, fallamos en
    # segundos y no despues de procesar un millon de filas.
    source_month = parse_source_month(csv_paths)

    logger.info("Iniciando extraccion y limpieza de %s archivo(s)", len(csv_paths))
    clean_df = extract_and_clean(csv_paths)
    logger.info("Filas tras limpieza: %s", len(clean_df))

    # Antes de cargar: el mes del nombre del archivo decide que particion se
    # reemplaza, asi que se comprueba contra el contenido.
    outside = check_source_month(clean_df, source_month)
    if outside:
        logger.warning("Viajes que terminan fuera del mes %s: %s", source_month, outside)

    logger.info("Iniciando carga a BigQuery")
    config = BigQueryConfig.from_env()
    load_to_bigquery(clean_df, config, source_month, client=client)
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
    # El logging se configura solo al correr como script. Si se hiciera al
    # importar el modulo, se impondria a quien lo importe (Airflow, pytest,
    # un notebook), que ya tiene su propia configuracion.
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    try:
        main()
    except Exception:
        logger.exception("El pipeline fallo")
        sys.exit(1)
