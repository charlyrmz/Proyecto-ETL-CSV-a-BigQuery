"""
Punto de entrada del pipeline ETL completo.

Uso:
    # Descarga el ZIP del mes, lo extrae a data/raw/202606/ y lo carga:
    python -m citibike_etl.pipeline --month 202606

    # O con CSV ya descargados (todos los del mes):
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
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from google.cloud import bigquery

from citibike_etl.config import RAW_DATA_DIR, BigQueryConfig
from citibike_etl.download import download_month, extract_month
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
    archivo, lo crudo nunca pasa de un archivo (un millon de filas, o 1.3
    millones en el formato -partN) y el pico bajo a 3.6 GB (ver README,
    "Memoria").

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


def run_pipeline(csv_paths: list[str], client: bigquery.Client | None = None) -> dict:
    """
    Corre el ETL de un mes completo: extrae, limpia, valida y carga.

    client se pasa tal cual a load_to_bigquery: desde la linea de comandos
    se omite; un orquestador como Airflow pasa el suyo.

    Devuelve lo que devuelve load_to_bigquery ({"filas", "inicio_carga"}),
    con lo que Airflow verifica despues la particion.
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
        logger.warning("Viajes que ni empiezan ni terminan en el mes %s: %s", source_month, outside)

    logger.info("Iniciando carga a BigQuery")
    config = BigQueryConfig.from_env()
    carga = load_to_bigquery(clean_df, config, source_month, client=client)
    logger.info("Carga completada en %s (particion %s)", config.full_table_id, source_month)
    return carga


def run_month(
    month: int,
    client: bigquery.Client | None = None,
    raw_dir: Path = RAW_DATA_DIR,
) -> None:
    """
    Corre un mes completo desde el bucket: descarga, extrae y corre el ETL.

    Los CSV que se procesan son los que lista el ZIP (ver download.py), no
    los que haya en la carpeta. Volver a correr un mes no lo descarga de
    nuevo si el ZIP ya esta completo, y la carga reemplaza su particion.
    """
    zip_path = download_month(month, raw_dir=raw_dir)
    csv_paths = extract_month(zip_path, month)
    run_pipeline([str(path) for path in csv_paths], client=client)


def main(argv: list[str] | None = None) -> None:
    # Lee el archivo .env (si existe) y lo vuelca a variables de entorno.
    # Se hace aqui, en el punto de entrada, y no al importar config.py:
    # asi los tests nunca leen tu .env real por accidente. Las variables
    # que ya existan en el entorno (por ejemplo en CI) tienen prioridad.
    load_dotenv()

    parser = argparse.ArgumentParser(description="Pipeline ETL de Citi Bike: CSV a BigQuery")
    parser.add_argument(
        "csv_paths",
        nargs="*",
        help="Ruta(s) a los CSV crudos de Citi Bike de un mismo mes (un mes puede venir partido en varios archivos)",
    )
    parser.add_argument(
        "--month",
        type=int,
        help="Mes AAAAMM a descargar del bucket publico y cargar (desde 202401), en vez de pasar CSV",
    )
    args = parser.parse_args(argv)
    if bool(args.csv_paths) == (args.month is not None):
        parser.error("indica los CSV de un mes o --month AAAAMM, pero no ambos")

    if args.month is not None:
        run_month(args.month)
    else:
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
