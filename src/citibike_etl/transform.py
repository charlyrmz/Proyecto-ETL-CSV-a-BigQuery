"""
Etapa de transformacion (Transform) del pipeline ETL.

Reglas de limpieza aplicadas, en orden:

1. Conversion de tipos: started_at y ended_at de texto a datetime,
   interpretados como hora de Nueva York y convertidos a UTC.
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
7. Normalizacion de IDs y nombres de estacion, para que una misma
   estacion no aparezca escrita de dos formas.
8. Columnas de calidad (exceeds_24h, missing_end_location): marcan
   viajes dudosos sin borrarlos.

Cada paso se expone como funcion independiente para poder probarlo por
separado en los tests, y clean_trips() las encadena todas.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from citibike_etl.config import SOURCE_TIMEZONE, VALID_MEMBER_TYPES, VALID_RIDEABLE_TYPES


def _local_to_utc(naive: pd.Series) -> pd.Series:
    """
    Interpreta horas locales de Nueva York (sin zona) y las pasa a UTC.

    Dos casos especiales por el horario de verano:
    - Cuando el reloj se atrasa (noviembre), la hora 01:00-01:59 ocurre
      dos veces y el CSV no dice cual. Asumimos la primera (horario de
      verano). El error maximo es de una hora, en unas pocas filas al ano.
    - Cuando el reloj se adelanta (marzo), 02:00-02:59 no existe. Si
      llega una hora asi, la movemos al primer instante valido (03:00).
    """
    return naive.dt.tz_localize(
        SOURCE_TIMEZONE,
        ambiguous=np.ones(len(naive), dtype=bool),
        nonexistent="shift_forward",
    ).dt.tz_convert("UTC")


def parse_datetimes(df: pd.DataFrame) -> pd.DataFrame:
    """
    Convierte started_at y ended_at de texto a datetime en UTC.

    BigQuery guarda TIMESTAMP como un instante absoluto en UTC. Si le
    mandamos una hora "ingenua" (sin zona), asume que ya es UTC, y un
    viaje de las 08:00 en Nueva York quedaria registrado como si fuera
    4 o 5 horas antes. Por eso localizamos primero y luego convertimos.
    """
    df = df.copy()
    for column in ("started_at", "ended_at"):
        naive = pd.to_datetime(df[column], errors="coerce")
        df[column] = _local_to_utc(naive)
    return df


STATION_ID_COLUMNS = ("start_station_id", "end_station_id")
STATION_NAME_COLUMNS = ("start_station_name", "end_station_name")


def normalize_station_fields(df: pd.DataFrame) -> pd.DataFrame:
    """
    Unifica las distintas formas en que Citi Bike escribe la misma estacion.

    En febrero de 2026 casi todos los IDs tienen la forma NNNN.NN, pero hay
    variantes de la misma estacion (mismo nombre y ubicacion):
    - "3776.1" junto a "3776.10": se perdio el cero final.
    - "5308.04_" junto a "5308.04": guion bajo al final, y el nombre con un
      espacio de mas ("Metropolitan Ave & Bedford Ave ").
    Sin normalizar, cualquier conteo por estacion parte esas estaciones en
    dos. IDs con otro formato (por ejemplo "HB101", de Hoboken) se dejan igual.
    """
    df = df.copy()
    for column in STATION_ID_COLUMNS:
        ids = df[column].str.strip().str.rstrip("_")
        df[column] = ids.str.replace(r"^(\d+\.\d)$", r"\g<1>0", regex=True)
    for column in STATION_NAME_COLUMNS:
        df[column] = df[column].str.strip()
    return df


# En febrero de 2026, 591 viajes duran exactamente ~25 h y casi todos sin
# destino: todo indica que el sistema cierra asi las bicis no devueltas.
MAX_PLAUSIBLE_TRIP_MINUTES = 24 * 60


def add_quality_flags(df: pd.DataFrame) -> pd.DataFrame:
    """
    Marca viajes con datos dudosos en vez de borrarlos.

    - exceeds_24h: la duracion supera 24 h. Probablemente una bici no
      devuelta; su duracion no es un tiempo de viaje real.
    - missing_end_location: no hay coordenadas de destino.

    Son viajes que si ocurrieron (casi todos los que no tienen destino son
    de bici electrica y duran lo normal), asi que se conservan. Quien
    analice decide: para tiempos de viaje se filtran, para demanda no.
    """
    df = df.copy()
    df["exceeds_24h"] = df["trip_duration_minutes"] > MAX_PLAUSIBLE_TRIP_MINUTES
    df["missing_end_location"] = df["end_lat"].isna() | df["end_lng"].isna()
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
    df = normalize_station_fields(df)
    df = add_quality_flags(df)
    return df.reset_index(drop=True)
