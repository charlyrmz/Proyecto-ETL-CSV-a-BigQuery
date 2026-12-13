"""Pruebas para citibike_etl.transform"""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from citibike_etl.extract import extract_trips
from citibike_etl.load import PARTITION_FIELD, TABLE_SCHEMA
from citibike_etl.transform import (
    SourceMonthMismatchError,
    TimestampParseError,
    add_quality_flags,
    add_trip_duration_minutes,
    check_parse_rate,
    check_source_month,
    clean_trips,
    count_unparseable,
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
    largo = _like_r001(raw_df, ride_id="LARGO", ended_at="2025-05-02 09:00:00")
    sin_destino = _like_r001(raw_df, ride_id="SIN_DESTINO")
    raw = pd.concat([raw_df, largo, sin_destino], ignore_index=True)
    raw.loc[raw["ride_id"] == "SIN_DESTINO", ["end_lat", "end_lng"]] = np.nan
    df = clean_trips(raw)

    # Las 3 filas validas del fixture mas las 2 dudosas: marcar no borra.
    assert sorted(df["ride_id"]) == ["LARGO", "R001", "R002", "R003", "SIN_DESTINO"]
    marcadas = df.set_index("ride_id")
    assert marcadas.loc["LARGO", "exceeds_24h"]
    assert marcadas.loc["SIN_DESTINO", "missing_end_location"]
    assert df["exceeds_24h"].dtype == bool
    assert df["missing_end_location"].dtype == bool


# --- Casos encontrados en la revision independiente ------------------------


def _like_r001(raw_df, **overrides):
    """Una fila igual a R001 (viaje valido de 15 min) con algunos campos cambiados."""
    row = raw_df[raw_df["ride_id"] == "R001"].head(1).copy()
    for column, value in overrides.items():
        row[column] = value
    return row


def test_parse_datetimes_acepta_horas_con_y_sin_milisegundos():
    # Formato real de Citi Bike (con milisegundos) mezclado con otros. Sin
    # format="ISO8601", pandas convertia en nulo lo que no coincidiera con
    # el primer valor.
    df = parse_datetimes(
        _trips(
            ("2026-02-06 17:20:08.324", "2026-02-06 17:30:00.000"),
            ("2026-02-06 17:20:08", "2026-02-06 17:30:00"),
            ("2026-02-06T17:20:08", "2026-02-06T17:30:00"),
        )
    )
    assert df["started_at"].notna().all()
    assert df["ended_at"].notna().all()
    assert df.loc[0, "started_at"] == pd.Timestamp("2026-02-06 22:20:08.324", tz="UTC")


def test_viaje_que_cruza_el_atraso_de_reloj_no_queda_negativo():
    # 01:50 en horario de verano -> 01:10 ya en horario estandar: 20 minutos.
    df = parse_datetimes(_trips(("2026-11-01 01:50:00", "2026-11-01 01:10:00")))
    df = add_trip_duration_minutes(df)
    assert df.loc[0, "trip_duration_minutes"] == 20


def test_count_unparseable_cuenta_horas_ilegibles():
    raw = _trips(("2026-02-01 08:00:00", "no-es-fecha"), ("2026-02-01 08:00:00", "2026-02-01 08:10:00"))
    assert count_unparseable(raw, parse_datetimes(raw)) == 1


def test_count_unparseable_no_cuenta_celdas_vacias(raw_df):
    # R006 trae started_at vacio: es un dato faltante, no un formato raro.
    assert count_unparseable(raw_df, parse_datetimes(raw_df)) == 0


def test_check_parse_rate_falla_si_muchas_horas_no_se_leen():
    with pytest.raises(TimestampParseError, match="2 horas de 1000"):
        check_parse_rate(2, 1000)


def test_check_parse_rate_acepta_hasta_el_umbral():
    check_parse_rate(1, 1000)  # 0.1% exacto: no falla.
    check_parse_rate(0, 0)  # sin filas no hay division entre cero.


def test_clean_trips_aplica_el_umbral_de_horas():
    raw = _trips(("2026-02-01 08:00:00", "no-es-fecha"), ("2026-02-01 08:00:00", "2026-02-01 08:10:00"))
    with pytest.raises(TimestampParseError):
        clean_trips(raw)


def test_clean_trips_descarta_ride_id_nulos(raw_df):
    nulos = pd.concat([_like_r001(raw_df, ride_id=None)] * 2, ignore_index=True)
    df = clean_trips(pd.concat([raw_df, nulos], ignore_index=True))
    assert df["ride_id"].notna().all()
    assert len(df) == 3


def test_clean_trips_conserva_la_copia_valida_de_un_duplicado(raw_df):
    invalida = _like_r001(raw_df, ride_id="X", rideable_type="scooter")
    valida = _like_r001(raw_df, ride_id="X")
    df = clean_trips(pd.concat([raw_df, invalida, valida], ignore_index=True))
    assert (df["ride_id"] == "X").sum() == 1


def test_clean_trips_avisa_categorias_no_reconocidas(raw_df, caplog):
    with caplog.at_level("WARNING", logger="citibike_etl.transform"):
        clean_trips(raw_df)
    assert "scooter" in caplog.text


def test_estacion_vacia_queda_nula():
    df = normalize_station_fields(_stations(["  ", "_"], [" ", "Est"]))
    assert df["start_station_id"].isna().all()
    assert pd.isna(df.loc[0, "start_station_name"])


def test_clean_trips_devuelve_las_columnas_del_esquema_de_bigquery(raw_df):
    df = clean_trips(raw_df)
    esperadas = [field.name for field in TABLE_SCHEMA if field.name != PARTITION_FIELD]
    assert sorted(df.columns) == sorted(esperadas)


def _trips_local(*pairs):
    """Viajes ya limpios: (inicio, fin) en hora de Nueva York, convertidos a UTC."""
    df = pd.DataFrame({"started_at": [a for a, _ in pairs], "ended_at": [b for _, b in pairs]})
    for column in df:
        df[column] = pd.to_datetime(df[column]).dt.tz_localize("America/New_York").dt.tz_convert("UTC")
    return df


TYPICAL = ("2026-02-10 08:00", "2026-02-10 08:15")


def test_check_source_month_compara_en_hora_de_nueva_york():
    # 23:30 del 28 de febrero en Nueva York ya es 1 de marzo en UTC: cuenta como febrero.
    df = _trips_local(("2026-02-28 23:10", "2026-02-28 23:30"))
    assert check_source_month(df, 202602) == 0


def test_check_source_month_acepta_las_dos_reglas_de_citi_bike():
    # El formato viejo asigna cada viaje al mes en que termino; el nuevo, al
    # mes en que empezo. Un viaje que cruza el cambio de mes es valido en ambos.
    df = _trips_local(
        ("2026-01-31 23:50", "2026-02-01 00:10"),  # termina en febrero
        ("2026-02-28 23:50", "2026-03-01 00:20"),  # empieza en febrero
    )
    assert check_source_month(df, 202602) == 0


def test_check_source_month_cuenta_los_viajes_fuera_del_mes():
    df = _trips_local(*[TYPICAL] * 1999, ("2026-03-01 00:10", "2026-03-01 00:30"))
    assert check_source_month(df, 202602) == 1


def test_check_source_month_acepta_hasta_el_umbral():
    # 2 de 2,000 es 0.1% exacto: se avisa, pero no se detiene.
    df = _trips_local(
        *[TYPICAL] * 1998,
        ("2026-03-01 00:10", "2026-03-01 00:30"),
        ("2026-01-31 22:00", "2026-01-31 23:00"),
    )
    assert check_source_month(df, 202602) == 2


def test_check_source_month_falla_si_el_archivo_es_de_otro_mes():
    # Un archivo de marzo guardado con nombre de febrero.
    df = _trips_local(("2026-03-05 08:00", "2026-03-05 08:20"), ("2026-03-06 09:00", "2026-03-06 09:30"))
    with pytest.raises(SourceMonthMismatchError, match="202602"):
        check_source_month(df, 202602)
