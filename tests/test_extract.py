"""Pruebas para citibike_etl.extract"""

from pathlib import Path

import pytest

from citibike_etl.extract import SchemaMismatchError, extract_trips

FIXTURES_DIR = Path(__file__).parent / "fixtures"
SAMPLE_CSV = FIXTURES_DIR / "sample_trips.csv"


def test_extract_trips_lee_el_numero_correcto_de_filas():
    df = extract_trips(SAMPLE_CSV)
    assert len(df) == 9


def test_extract_trips_conserva_todas_las_columnas_esperadas():
    df = extract_trips(SAMPLE_CSV)
    assert "ride_id" in df.columns
    assert "member_casual" in df.columns


def test_extract_trips_lanza_error_si_el_archivo_no_existe():
    with pytest.raises(FileNotFoundError):
        extract_trips("ruta/que/no/existe.csv")


def test_extract_trips_lanza_error_si_falta_una_columna(tmp_path):
    # Creamos un CSV invalido sobre la marcha, le falta member_casual.
    csv_invalido = tmp_path / "invalido.csv"
    csv_invalido.write_text(
        "ride_id,rideable_type,started_at,ended_at,start_station_name,"
        "start_station_id,end_station_name,end_station_id,start_lat,"
        "start_lng,end_lat,end_lng\n"
        "R001,classic_bike,2025-05-01 08:00:00,2025-05-01 08:15:00,A,1,B,2,1.0,1.0,1.0,1.0\n"
    )

    with pytest.raises(SchemaMismatchError):
        extract_trips(csv_invalido)
