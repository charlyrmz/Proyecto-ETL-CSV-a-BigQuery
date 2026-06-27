"""
Etapa de transformacion (Transform) del pipeline ETL.

Reglas de limpieza aplicadas, en orden:

1. Conversion de tipos: started_at y ended_at de texto a datetime.
2. Eliminacion de filas con ride_id duplicado (puede pasar si se
   concatenan varios CSV o si Citi Bike publica un registro dos veces).
3. Eliminacion de filas con started_at o ended_at nulos (un viaje sin
   tiempo de inicio o fin no es analizable).
4. Eliminacion de viajes con duracion negativa o igual a cero (el viaje
   termino antes o al mismo tiempo en que empezo, lo cual indica un
   error de registro, no un viaje real).
5. Calculo de una columna nueva: trip_duration_minutes.
6. Filtrado de valores fuera de rango en rideable_type y member_casual,
   por si llegara a aparecer un valor que no reconocemos.

Cada paso se expone como funcion independiente para poder probarlo por
separado en los tests, y clean_trips() las encadena todas.
"""

from __future__ import annotations

import pandas as pd

from citibike_etl.config import VALID_MEMBER_TYPES, VALID_RIDEABLE_TYPES


def parse_datetimes(df: pd.DataFrame) -> pd.DataFrame:
    """Convierte started_at y ended_at de texto a datetime de pandas."""
    df = df.copy()
    df["started_at"] = pd.to_datetime(df["started_at"], errors="coerce")
    df["ended_at"] = pd.to_datetime(df["ended_at"], errors="coerce")
    return df


def drop_duplicate_rides(df: pd.DataFrame) -> pd.DataFrame:
    """Elimina filas con ride_id repetido, conservando la primera aparicion."""
    return df.drop_duplicates(subset="ride_id", keep="first")


def drop_missing_timestamps(df: pd.DataFrame) -> pd.DataFrame:
    """Elimina filas donde started_at o ended_at quedaron nulos tras el parseo."""
    return df.dropna(subset=["started_at", "ended_at"])


def add_trip_duration_minutes(df: pd.DataFrame) -> pd.DataFrame:
    """Agrega la columna trip_duration_minutes a partir de started_at y ended_at."""
    df = df.copy()
    duration = df["ended_at"] - df["started_at"]
    df["trip_duration_minutes"] = (duration.dt.total_seconds() / 60).round(2)
    return df


def drop_invalid_durations(df: pd.DataFrame) -> pd.DataFrame:
    """Elimina viajes con duracion menor o igual a cero."""
    return df[df["trip_duration_minutes"] > 0]


def filter_valid_categories(df: pd.DataFrame) -> pd.DataFrame:
    """Conserva solo filas con rideable_type y member_casual reconocidos."""
    mask_rideable = df["rideable_type"].isin(VALID_RIDEABLE_TYPES)
    mask_member = df["member_casual"].isin(VALID_MEMBER_TYPES)
    return df[mask_rideable & mask_member]


def clean_trips(df: pd.DataFrame) -> pd.DataFrame:
    """
    Aplica toda la cadena de limpieza sobre un DataFrame crudo de viajes.

    Esta es la funcion que se usa en produccion; las funciones de arriba
    existen para poder probarlas (y entenderlas) una por una.
    """
    df = parse_datetimes(df)
    df = drop_duplicate_rides(df)
    df = drop_missing_timestamps(df)
    df = add_trip_duration_minutes(df)
    df = drop_invalid_durations(df)
    df = filter_valid_categories(df)
    return df.reset_index(drop=True)
