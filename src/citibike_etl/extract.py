"""
Etapa de extraccion (Extract) del pipeline ETL.

Responsabilidad unica: leer el CSV crudo de Citi Bike y devolver un
DataFrame, validando que el esquema sea el esperado antes de continuar.
"""

from __future__ import annotations

import re
from pathlib import Path

import pandas as pd

from citibike_etl.config import EXPECTED_RAW_COLUMNS

RAW_STRING_DTYPES = {
    "ride_id": str,
    "rideable_type": str,
    "start_station_name": str,
    "start_station_id": str,
    "end_station_name": str,
    "end_station_id": str,
    "member_casual": str,
}


class SchemaMismatchError(Exception):
    """
    Se lanza cuando el CSV no tiene las columnas que esperamos.

    Citi Bike ha cambiado su esquema de columnas mas de una vez en su
    historia (ver README). Preferimos fallar aqui, de forma explicita,
    en vez de que transform.py reciba columnas inesperadas y produzca
    resultados silenciosamente incorrectos.
    """


MONTHLY_FILE_PATTERN = re.compile(r"(\d{4})(0[1-9]|1[0-2])-citibike-tripdata(_\d+)?\.csv")


def parse_source_month(csv_paths: list[str | Path]) -> int:
    """
    Obtiene el mes (entero AAAAMM) a partir de los nombres de archivo.

    Como la carga reemplaza el mes completo, aqui se rechaza todo lo que
    dejaria ese mes mal o incompleto: archivos repetidos, de meses
    distintos, de Jersey City (prefijo JC-, que pisarian los de Nueva
    York) o un mes partido al que le falta alguno de sus CSV.
    """
    if not csv_paths:
        raise ValueError("Se necesita al menos un archivo CSV.")

    paths = [Path(path) for path in csv_paths]
    resolved = {path.resolve() for path in paths}
    if len(resolved) != len(paths):
        raise ValueError("Hay archivos CSV repetidos.")

    months = set()
    for path in paths:
        match = MONTHLY_FILE_PATTERN.fullmatch(path.name)
        if match is None:
            raise ValueError(
                f"Nombre de archivo no reconocido: {path.name}. Se espera "
                "AAAAMM-citibike-tripdata.csv o AAAAMM-citibike-tripdata_N.csv."
            )
        months.add(match[1] + match[2])
    if len(months) > 1:
        raise ValueError(f"Los archivos son de meses distintos: {sorted(months)}.")
    month = months.pop()

    missing = [
        sibling.name
        for folder in {path.resolve().parent for path in paths}
        for sibling in folder.glob(f"{month}-citibike-tripdata*.csv")
        if MONTHLY_FILE_PATTERN.fullmatch(sibling.name) and sibling.resolve() not in resolved
    ]
    if missing:
        raise ValueError(f"Faltan archivos del mes {month}: {sorted(missing)}.")

    return int(month)


def extract_trips(csv_path: str | Path) -> pd.DataFrame:
    """
    Lee un archivo CSV de viajes de Citi Bike.

    Parameters
    ----------
    csv_path:
        Ruta al archivo CSV descargado del bucket publico de Citi Bike
        (https://s3.amazonaws.com/tripdata/index.html).

    Returns
    -------
    pd.DataFrame
        DataFrame con los datos crudos, sin transformar.

    Raises
    ------
    FileNotFoundError
        Si la ruta no existe.
    SchemaMismatchError
        Si el CSV no contiene las columnas esperadas.
    """
    csv_path = Path(csv_path)

    if not csv_path.exists():
        raise FileNotFoundError(f"No se encontro el archivo: {csv_path}")

    # Las columnas de texto se leen explicitamente como str. Si dejamos
    # que pandas adivine y un archivo (o un bloque de el) solo trae IDs
    # que parecen numeros, "4404.10" se lee como 4404.1: el ID ya no es
    # el que publico Citi Bike y el tipo cambia de un archivo a otro.
    df = pd.read_csv(csv_path, dtype=RAW_STRING_DTYPES)

    missing_columns = set(EXPECTED_RAW_COLUMNS) - set(df.columns)
    if missing_columns:
        raise SchemaMismatchError(
            f"Al CSV le faltan columnas esperadas: {sorted(missing_columns)}. "
            f"Columnas encontradas: {sorted(df.columns)}. "
            "Es posible que Citi Bike haya cambiado su esquema; revisa "
            "config.EXPECTED_RAW_COLUMNS."
        )

    return df


def extract_many(csv_paths: list[str | Path]) -> pd.DataFrame:
    """
    Lee varios CSV y los une en un solo DataFrame.

    Citi Bike parte los meses grandes en varios archivos dentro del mismo
    ZIP (por ejemplo 202602-citibike-tripdata_1.csv y _2.csv, de maximo
    un millon de filas cada uno). Cada archivo se valida por separado
    con extract_trips antes de unirlos.
    """
    if not csv_paths:
        raise ValueError("Se necesita al menos un archivo CSV.")

    frames = [extract_trips(path) for path in csv_paths]
    return pd.concat(frames, ignore_index=True)
