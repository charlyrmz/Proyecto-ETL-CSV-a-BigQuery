"""
Etapa de transformacion (Transform) del pipeline ETL.

Reglas de limpieza aplicadas, en orden:

1. Conversion de tipos: started_at y ended_at de texto a datetime,
   interpretados como hora de Nueva York y convertidos a UTC. Si una
   proporcion anormal de horas del mes no se puede leer, el pipeline se
   detiene.
2. Eliminacion de filas con started_at o ended_at nulos (un viaje sin
   tiempo de inicio o fin no es analizable).
3. Calculo de una columna nueva: trip_duration_minutes.
4. Eliminacion de viajes con duracion negativa o igual a cero (el viaje
   termino antes o al mismo tiempo en que empezo, lo cual indica un
   error de registro, no un viaje real).
5. Filtrado de valores fuera de rango en rideable_type y member_casual,
   por si llegara a aparecer un valor que no reconocemos (se avisa en el log).
6. Eliminacion de filas sin ride_id.
7. Eliminacion de filas con ride_id duplicado (puede pasar si se
   concatenan varios CSV o si Citi Bike publica un registro dos veces).
   Va despues de las validaciones: asi, si de un viaje llegan una copia
   invalida y una valida, se conserva la valida.
8. Normalizacion de IDs y nombres de estacion, para que una misma
   estacion no aparezca escrita de dos formas.
9. Columnas de calidad (exceeds_24h, missing_end_location): marcan
   viajes dudosos sin borrarlos.

Cada paso se expone como funcion independiente para poder probarlo por
separado en los tests, y clean_trips() las encadena todas, registrando en
el log cuantas filas descarta cada regla.
"""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd

from citibike_etl.config import SOURCE_TIMEZONE, VALID_MEMBER_TYPES, VALID_RIDEABLE_TYPES

logger = logging.getLogger(__name__)

# Proporcion maxima de horas que pueden venir escritas y aun asi no leerse.
# En febrero de 2026 no hay ninguna; si un mes supera este limite, lo mas
# probable es un cambio de formato y es mejor detenerse que perder filas.
MAX_UNPARSEABLE_FRACTION = 0.001


class TimestampParseError(Exception):
    """Se lanza cuando demasiadas horas del CSV no se pueden interpretar."""


def _localize(naive: pd.Series, *, ambiguous_as_dst: bool) -> pd.Series:
    """Interpreta horas locales de Nueva York (sin zona) y las pasa a UTC."""
    return naive.dt.tz_localize(
        SOURCE_TIMEZONE,
        ambiguous=np.full(len(naive), ambiguous_as_dst, dtype=bool),
        nonexistent="shift_forward",
    ).dt.tz_convert("UTC")


def parse_datetimes(df: pd.DataFrame) -> pd.DataFrame:
    """
    Convierte started_at y ended_at de texto a datetime en UTC.

    BigQuery guarda TIMESTAMP como un instante absoluto en UTC. Si le
    mandamos una hora "ingenua" (sin zona), asume que ya es UTC, y un
    viaje de las 08:00 en Nueva York quedaria registrado como si fuera
    4 o 5 horas antes. Por eso localizamos primero y luego convertimos.

    format="ISO8601" acepta horas con y sin milisegundos en la misma
    columna. Sin el, pandas deduce el formato del primer valor y convierte
    en nulo, sin avisar, todo lo que no coincida.

    Casos especiales por el horario de verano:
    - Cuando el reloj se adelanta (marzo), 02:00-02:59 no existe. Si llega
      una hora asi, la movemos al primer instante valido (03:00).
    - Cuando el reloj se atrasa (noviembre), 01:00-01:59 ocurre dos veces y
      el CSV no dice cual. Asumimos la primera (horario de verano), salvo
      que el fin del viaje quede antes del inicio: entonces el fin es la
      segunda (horario estandar). Ejemplo: 01:50 -> 01:10 es un viaje de
      20 minutos, no uno de -40. En los viajes que quedan dudosos el error
      maximo es de una hora.
    """
    df = df.copy()
    started = pd.to_datetime(df["started_at"], errors="coerce", format="ISO8601")
    ended = pd.to_datetime(df["ended_at"], errors="coerce", format="ISO8601")

    df["started_at"] = _localize(started, ambiguous_as_dst=True)
    ended_dst = _localize(ended, ambiguous_as_dst=True)
    ended_std = _localize(ended, ambiguous_as_dst=False)
    # Fuera de la hora repetida, ended_dst y ended_std son el mismo instante.
    df["ended_at"] = ended_dst.where(~(ended_dst < df["started_at"]), ended_std)
    return df


def count_unparseable(raw: pd.DataFrame, parsed: pd.DataFrame) -> int:
    """
    Cuenta las horas que venian escritas pero no se pudieron leer.

    Las celdas vacias no cuentan: esas ya venian sin dato.
    """
    unparseable = 0
    for column in ("started_at", "ended_at"):
        unparseable += int((raw[column].notna() & parsed[column].isna()).sum())
    return unparseable


def check_parse_rate(unparseable: int, total_rows: int) -> None:
    """
    Lanza TimestampParseError si la proporcion de horas que no se pudieron
    leer supera MAX_UNPARSEABLE_FRACTION.

    Recibe conteos y no DataFrames para poder aplicarse al mes completo:
    un mes viene partido en varios CSV y el umbral se mide sobre la suma.
    Medido por archivo, un ultimo archivo chico con 5 horas ilegibles en
    4,000 filas detendria un mes de 3 millones.
    """
    if total_rows and unparseable / total_rows > MAX_UNPARSEABLE_FRACTION:
        raise TimestampParseError(
            f"{unparseable} horas de {total_rows} filas no se pudieron interpretar. "
            "Probablemente cambio el formato de started_at / ended_at en el CSV."
        )


class SourceMonthMismatchError(Exception):
    """Se lanza cuando los viajes ni empiezan ni terminan en el mes que dice el nombre del archivo."""


# Proporcion maxima de viajes que pueden caer fuera del mes del archivo.
MAX_OUT_OF_MONTH_FRACTION = 0.001


def _local_month(timestamps: pd.Series) -> pd.Series:
    local = timestamps.dt.tz_convert(SOURCE_TIMEZONE)
    return local.dt.year * 100 + local.dt.month


def check_source_month(df: pd.DataFrame, source_month: int) -> int:
    """
    Cuenta los viajes que ni empiezan ni terminan en source_month (AAAAMM).

    La particion de BigQuery se decide por el nombre del archivo. Si un
    archivo trae los viajes de otro mes (por ejemplo, renombrado a mano),
    la carga reemplazaria el mes equivocado sin ningun error. Si la
    proporcion supera MAX_OUT_OF_MONTH_FRACTION se lanza
    SourceMonthMismatchError.

    Un viaje cuenta como del mes si empieza o termina en el, porque Citi
    Bike usa dos reglas segun el formato del ZIP: el formato de siempre
    (_N.csv) asigna cada viaje al mes en que termino, y el nuevo
    (-partN.csv) al mes en que empezo. Asi la validacion no depende de cual
    use cada mes.

    Se compara en hora de Nueva York, no en UTC: un viaje que termina el
    28 de febrero a las 23:30 en Nueva York es de febrero, aunque en UTC
    ya sea 1 de marzo.
    """
    in_month = (_local_month(df["started_at"]) == source_month) | (
        _local_month(df["ended_at"]) == source_month
    )
    outside = int((~in_month).sum())
    if len(df) and outside / len(df) > MAX_OUT_OF_MONTH_FRACTION:
        raise SourceMonthMismatchError(
            f"{outside} de {len(df)} viajes ni empiezan ni terminan en el mes {source_month}. "
            "Revisa que el nombre del archivo corresponda a su contenido."
        )
    return outside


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
    Un ID o nombre que queda vacio tras limpiarlo se guarda como nulo.
    """
    df = df.copy()
    for column in STATION_ID_COLUMNS:
        ids = df[column].str.strip().str.rstrip("_")
        ids = ids.str.replace(r"^(\d+\.\d)$", r"\g<1>0", regex=True)
        df[column] = ids.mask(ids == "")
    for column in STATION_NAME_COLUMNS:
        names = df[column].str.strip()
        df[column] = names.mask(names == "")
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
    # ignore_index evita una copia extra del DataFrame al reiniciar el indice.
    return df.drop_duplicates(subset="ride_id", keep="first", ignore_index=True)


def drop_missing_ride_ids(df: pd.DataFrame) -> pd.DataFrame:
    """
    Elimina filas sin ride_id.

    Sin este paso, drop_duplicates trata todos los nulos como iguales:
    varios viajes sin ID se juntarian en una sola fila y esa se cargaria.
    """
    return df.dropna(subset=["ride_id"])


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
    """
    Conserva solo filas con rideable_type y member_casual reconocidos.

    Los valores desconocidos se avisan en el log: si Citi Bike agrega un
    tipo de bici nuevo, se nota en vez de perderse en silencio.
    """
    mask_rideable = df["rideable_type"].isin(VALID_RIDEABLE_TYPES)
    mask_member = df["member_casual"].isin(VALID_MEMBER_TYPES)
    for column, mask in (("rideable_type", mask_rideable), ("member_casual", mask_member)):
        unknown = df.loc[~mask, column].value_counts(dropna=False)
        if not unknown.empty:
            logger.warning("Valores no reconocidos en %s: %s", column, unknown.to_dict())
    return df[mask_rideable & mask_member]


def clean_trips(df: pd.DataFrame) -> pd.DataFrame:
    """
    Aplica toda la cadena de limpieza sobre un DataFrame crudo de viajes.

    Las funciones de arriba existen para poder probarlas (y entenderlas)
    una por una. Para un mes partido en varios CSV, el pipeline usa
    clean_file en cada archivo y aplica el umbral de horas al mes completo.
    """
    parsed = parse_datetimes(df)
    # El umbral se revisa antes de las demas reglas: si cambio el formato,
    # no tiene caso seguir limpiando.
    check_parse_rate(_count_and_log_unparseable(df, parsed), len(df))
    return _apply_rules(parsed)


def clean_file(df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    """
    Limpia un CSV y devuelve tambien cuantas horas no se pudieron leer.

    No aplica el umbral de horas ilegibles: eso lo decide quien sepa el
    total de filas del mes (ver check_parse_rate).
    """
    parsed = parse_datetimes(df)
    unparseable = _count_and_log_unparseable(df, parsed)
    return _apply_rules(parsed), unparseable


def _count_and_log_unparseable(raw: pd.DataFrame, parsed: pd.DataFrame) -> int:
    unparseable = count_unparseable(raw, parsed)
    if unparseable:
        logger.warning("Horas que no se pudieron interpretar: %s", unparseable)
    return unparseable


def _apply_rules(df: pd.DataFrame) -> pd.DataFrame:
    """Aplica las reglas 2 a 9 sobre un DataFrame con las horas ya convertidas."""
    steps = [
        ("timestamps nulos", drop_missing_timestamps),
        (None, add_trip_duration_minutes),
        ("duracion <= 0", drop_invalid_durations),
        ("categoria no reconocida", filter_valid_categories),
        ("ride_id nulo", drop_missing_ride_ids),
        ("ride_id duplicado", drop_duplicate_rides),
        (None, normalize_station_fields),
        (None, add_quality_flags),
    ]
    for rule, step in steps:
        before = len(df)
        df = step(df)
        if rule is not None:
            logger.info("Descartadas por %s: %s", rule, before - len(df))
    return df.reset_index(drop=True)
