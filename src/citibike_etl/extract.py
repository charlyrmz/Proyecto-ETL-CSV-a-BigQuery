"""
Etapa de extraccion (Extract) del pipeline ETL.

Responsabilidad unica: leer el CSV crudo de Citi Bike y devolver un
DataFrame, validando que el esquema sea el esperado antes de continuar.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from citibike_etl.config import EXPECTED_RAW_COLUMNS


class SchemaMismatchError(Exception):
    """
    Se lanza cuando el CSV no tiene las columnas que esperamos.

    Citi Bike ha cambiado su esquema de columnas mas de una vez en su
    historia (ver README). Preferimos fallar aqui, de forma explicita,
    en vez de que transform.py reciba columnas inesperadas y produzca
    resultados silenciosamente incorrectos.
    """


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

    df = pd.read_csv(csv_path)

    missing_columns = set(EXPECTED_RAW_COLUMNS) - set(df.columns)
    if missing_columns:
        raise SchemaMismatchError(
            f"Al CSV le faltan columnas esperadas: {sorted(missing_columns)}. "
            f"Columnas encontradas: {sorted(df.columns)}. "
            "Es posible que Citi Bike haya cambiado su esquema; revisa "
            "config.EXPECTED_RAW_COLUMNS."
        )

    return df
