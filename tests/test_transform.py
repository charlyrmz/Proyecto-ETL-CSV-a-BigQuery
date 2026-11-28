"""Pruebas para citibike_etl.transform"""

from pathlib import Path

import pandas as pd
import pytest

from citibike_etl.extract import extract_trips
from citibike_etl.transform import (
    add_quality_flags,
    add_trip_duration_minutes,
    clean_trips,
    drop_duplicate_rides,
    drop_invalid_durations,
    drop_missing_timestamps,
    filter_valid_categories,
    normalize_station_fields,
    parse_datetimes,
)

FIXTURES_DIR = Path(__file__).parent / "fixtures"
SAMPLE_CSV = FIXTURES_DIR / "sample_trips.csv"


@pytest.fixture
def raw_df():
    """DataFrame crudo, tal como sale de extract_trips, para cada test."""
    return extract_trips(SAMPLE_CSV)


def test_parse_datetimes_convierte_a_tipo_datetime(raw_df):
    df = parse_datetimes(raw_df)
    assert pd.api.types.is_datetime64_any_dtype(df["started_at"])
    assert pd.api.types.is_datetime64_any_dtype(df["ended_at"])


def test_drop_duplicate_rides_elimina_el_duplicado_de_R001(raw_df):
    df = drop_duplicate_rides(raw_df)
    apariciones_r001 = (df["ride_id"] == "R001").sum()
    assert apariciones_r001 == 1


def test_drop_missing_timestamps_elimina_R006(raw_df):
    df = parse_datetimes(raw_df)
    df = drop_missing_timestamps(df)
    assert "R006" not in df["ride_id"].values


def test_add_trip_duration_minutes_calcula_correctamente(raw_df):
    df = parse_datetimes(raw_df)
    df = add_trip_duration_minutes(df)
    duracion_r001 = df.loc[df["ride_id"] == "R001", "trip_duration_minutes"].iloc[0]
    assert duracion_r001 == pytest.approx(15.0)


def test_drop_invalid_durations_elimina_duracion_cero_y_negativa(raw_df):
    df = parse_datetimes(raw_df)
    df = add_trip_duration_minutes(df)
    df = drop_invalid_durations(df)
    # R004 tiene duracion 0, R005 tiene duracion negativa.
    assert "R004" not in df["ride_id"].values
    assert "R005" not in df["ride_id"].values


def test_filter_valid_categories_elimina_scooter_y_unknown(raw_df):
    df = filter_valid_categories(raw_df)
    assert "R007" not in df["ride_id"].values  # rideable_type invalido
    assert "R008" not in df["ride_id"].values  # member_casual invalido


def test_clean_trips_pipeline_completo_deja_solo_los_viajes_validos(raw_df):
    """
    De las 9 filas del fixture, R001 (una sola vez, sin su duplicado),
    R002 y R003 son los viajes validos. R004 a R008 tienen exactamente
    un problema cada uno (ver comentarios en tests/fixtures/sample_trips.csv).
    """
    df = clean_trips(raw_df)
    assert sorted(df["ride_id"].tolist()) == ["R001", "R002", "R003"]


def test_clean_trips_agrega_columna_de_duracion(raw_df):
    df = clean_trips(raw_df)
    assert "trip_duration_minutes" in df.columns
    assert (df["trip_duration_minutes"] > 0).all()


def test_clean_trips_no_deja_ride_id_duplicados(raw_df):
    df = clean_trips(raw_df)
    assert df["ride_id"].is_unique


# --- Zona horaria -----------------------------------------------------------
# Citi Bike publica la hora local de Nueva York sin zona. En 2026 el horario
# de verano empieza el 8 de marzo (02:00 -> 03:00) y termina el 1 de
# noviembre (02:00 -> 01:00).


def _trips(*pairs):
    return pd.DataFrame(
        {
            "started_at": [start for start, _ in pairs],
            "ended_at": [end for _, end in pairs],
        }
    )


def test_parse_datetimes_devuelve_utc():
    df = parse_datetimes(_trips(("2026-02-01 08:00:00", "2026-02-01 08:10:00")))
    assert str(df["started_at"].dt.tz) == "UTC"


def test_parse_datetimes_invierno_suma_5_horas():
    df = parse_datetimes(_trips(("2026-02-01 08:00:00", "2026-02-01 08:10:00")))
    assert df.loc[0, "started_at"] == pd.Timestamp("2026-02-01 13:00:00", tz="UTC")


def test_parse_datetimes_verano_suma_4_horas():
    df = parse_datetimes(_trips(("2026-07-01 08:00:00", "2026-07-01 08:10:00")))
    assert df.loc[0, "started_at"] == pd.Timestamp("2026-07-01 12:00:00", tz="UTC")


def test_duracion_correcta_cuando_se_adelanta_el_reloj():
    # 01:50 -> 03:10 local parece 80 min, pero a las 02:00 el reloj salto
    # a las 03:00: el viaje realmente duro 20 minutos.
    df = parse_datetimes(_trips(("2026-03-08 01:50:00", "2026-03-08 03:10:00")))
    df = add_trip_duration_minutes(df)
    assert df.loc[0, "trip_duration_minutes"] == 20


def test_hora_inexistente_se_mueve_a_las_3():
    df = parse_datetimes(_trips(("2026-03-08 02:30:00", "2026-03-08 03:10:00")))
    assert df.loc[0, "started_at"] == pd.Timestamp("2026-03-08 07:00:00", tz="UTC")


def test_hora_ambigua_se_asume_horario_de_verano():
    # 01:30 del 1 de noviembre ocurre dos veces; tomamos la primera (EDT, -4).
    df = parse_datetimes(_trips(("2026-11-01 01:30:00", "2026-11-01 01:45:00")))
    assert df.loc[0, "started_at"] == pd.Timestamp("2026-11-01 05:30:00", tz="UTC")


def test_timestamp_invalido_queda_nulo_sin_romper():
    df = parse_datetimes(_trips(("no-es-fecha", "2026-02-01 08:10:00")))
    assert pd.isna(df.loc[0, "started_at"])


# --- Normalizacion de estaciones --------------------------------------------


def _stations(start_ids, start_names=None):
    n = len(start_ids)
    names = start_names or ["Est"] * n
    return pd.DataFrame(
        {
            "start_station_id": start_ids,
            "end_station_id": start_ids,
            "start_station_name": names,
            "end_station_name": names,
        }
    )


def test_normaliza_id_sin_cero_final():
    df = normalize_station_fields(_stations(["3776.1", "3776.10"]))
    assert df["start_station_id"].tolist() == ["3776.10", "3776.10"]
    assert df["end_station_id"].tolist() == ["3776.10", "3776.10"]


def test_normaliza_id_con_guion_bajo_y_nombre_con_espacio():
    df = normalize_station_fields(
        _stations(["5308.04_", "5308.04"], ["Metropolitan Ave & Bedford Ave ", "Metropolitan Ave & Bedford Ave"])
    )
    assert df["start_station_id"].nunique() == 1
    assert df["start_station_name"].nunique() == 1


@pytest.mark.parametrize("station_id", ["4404.10", "6140.05", "HB101", "SYS016", "JC102"])
def test_no_cambia_ids_que_ya_estan_bien(station_id):
    df = normalize_station_fields(_stations([station_id]))
    assert df.loc[0, "start_station_id"] == station_id


def test_conserva_ids_nulos():
    df = normalize_station_fields(_stations([None, "3776.1"]))
    assert pd.isna(df.loc[0, "start_station_id"])
    assert df.loc[1, "start_station_id"] == "3776.10"


# --- Columnas de calidad ----------------------------------------------------


def test_marca_viajes_de_mas_de_24_horas():
    df = add_quality_flags(
        pd.DataFrame({"trip_duration_minutes": [10.0, 1440.0, 1440.5, 1500.0], "end_lat": 40.7, "end_lng": -74.0})
    )
    assert df["exceeds_24h"].tolist() == [False, False, True, True]


def test_marca_viajes_sin_coordenadas_de_destino():
    df = add_quality_flags(
        pd.DataFrame(
            {"trip_duration_minutes": 10.0, "end_lat": [40.7, None, 40.7], "end_lng": [-74.0, -74.0, None]}
        )
    )
    assert df["missing_end_location"].tolist() == [False, True, True]


def test_clean_trips_marca_sin_borrar(raw_df):
    df = clean_trips(raw_df)
    # Las mismas 3 filas validas del fixture (R001, R002, R003): marcar no borra.
    assert len(df) == 3
    assert df["exceeds_24h"].dtype == bool
    assert df["missing_end_location"].dtype == bool
