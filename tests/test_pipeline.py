"""Pruebas de citibike_etl.pipeline (sin BigQuery: la carga se simula)."""

import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest

from citibike_etl.pipeline import extract_and_clean, main, run_month, run_pipeline
from citibike_etl.transform import SourceMonthMismatchError, TimestampParseError

SAMPLE_CSV = Path(__file__).parent / "fixtures" / "sample_trips.csv"
# R001 ya viene en sample_trips.csv: repetirlo en el segundo archivo simula un
# viaje publicado en dos archivos del mismo mes.
SEGUNDO_ARCHIVO = (
    "R001,classic_bike,2025-05-01 08:00:00,2025-05-01 08:15:00,W 17 St & 8 Ave,116,"
    "E 118 St & Park Ave,3492,40.7417,-74.0014,40.8005,-73.9419,member\n"
    "R009,classic_bike,2025-05-02 08:00:00,2025-05-02 08:10:00,W 17 St & 8 Ave,116,"
    "E 118 St & Park Ave,3492,40.7417,-74.0014,40.8005,-73.9419,casual\n"
)


@pytest.fixture
def month_files(tmp_path):
    """Crea un mes partido en dos CSV; devuelve una funcion que recibe el mes AAAAMM."""

    def make(month):
        text = SAMPLE_CSV.read_text(encoding="utf-8")
        header = text.splitlines(keepends=True)[0]
        first = tmp_path / f"{month}-citibike-tripdata_1.csv"
        second = tmp_path / f"{month}-citibike-tripdata_2.csv"
        first.write_text(text, encoding="utf-8")
        second.write_text(header + SEGUNDO_ARCHIVO, encoding="utf-8")
        return [str(first), str(second)]

    return make


@pytest.fixture
def load():
    with patch("citibike_etl.pipeline.load_to_bigquery") as fake:
        yield fake


@pytest.fixture(autouse=True)
def bigquery_env(monkeypatch):
    # Se borran las opcionales: si estan definidas en la terminal de quien
    # corre las pruebas, cambiarian la tabla esperada.
    monkeypatch.setenv("GCP_PROJECT_ID", "proyecto")
    for name in ("BQ_DATASET_ID", "BQ_TABLE_ID", "BQ_LOCATION"):
        monkeypatch.delenv(name, raising=False)


HEADER = SAMPLE_CSV.read_text(encoding="utf-8").splitlines(keepends=True)[0]


def _row(ride_id, started_at, ended_at):
    return (
        f"{ride_id},classic_bike,{started_at},{ended_at},W 17 St & 8 Ave,116,"
        "E 118 St & Park Ave,3492,40.7417,-74.0014,40.8005,-73.9419,member\n"
    )


def _write_month(folder, month, *files):
    """Escribe cada lista de filas como un CSV del mes; devuelve las rutas."""
    paths = []
    for number, rows in enumerate(files, start=1):
        path = folder / f"{month}-citibike-tripdata_{number}.csv"
        path.write_text(HEADER + "".join(rows), encoding="utf-8")
        paths.append(str(path))
    return paths


def _valid_rows(count):
    return [_row(f"V{i}", "2025-05-03 08:00:00", "2025-05-03 08:10:00") for i in range(count)]


def test_extract_and_clean_deduplica_entre_archivos(month_files):
    df = extract_and_clean(month_files(202505))

    # De sample_trips.csv solo R001-R003 son validos; R009 viene del segundo archivo.
    assert sorted(df["ride_id"]) == ["R001", "R002", "R003", "R009"]
    assert df.index.tolist() == [0, 1, 2, 3]


def test_extract_and_clean_conserva_la_copia_valida_entre_archivos(tmp_path):
    # La copia de _1 termina antes de empezar (se descarta); la de _2 es valida.
    paths = _write_month(
        tmp_path,
        202505,
        [_row("R010", "2025-05-03 09:00:00", "2025-05-03 08:00:00")],
        [_row("R010", "2025-05-03 09:00:00", "2025-05-03 09:20:00")],
    )
    df = extract_and_clean(paths)

    assert df["ride_id"].tolist() == ["R010"]
    assert df.loc[0, "trip_duration_minutes"] == 20


def test_extract_and_clean_mide_el_umbral_de_horas_sobre_el_mes(tmp_path):
    # El segundo archivo tiene 1 hora ilegible en 1 fila (100% del archivo),
    # pero es 1 de 2,001 filas del mes: no se detiene.
    paths = _write_month(
        tmp_path,
        202505,
        _valid_rows(2000),
        [_row("ILEGIBLE", "no-es-hora", "2025-05-03 08:10:00")],
    )
    df = extract_and_clean(paths)

    assert len(df) == 2000


def test_extract_and_clean_falla_si_el_mes_tiene_muchas_horas_ilegibles(tmp_path):
    paths = _write_month(
        tmp_path,
        202505,
        _valid_rows(1000),
        [_row(f"ILEGIBLE{i}", "no-es-hora", "2025-05-03 08:10:00") for i in range(2)],
    )
    with pytest.raises(TimestampParseError, match="2 horas de 1002"):
        extract_and_clean(paths)


def test_extract_and_clean_falla_sin_archivos():
    with pytest.raises(ValueError, match="al menos un archivo"):
        extract_and_clean([])


def test_run_pipeline_carga_el_mes_una_sola_vez(month_files, load):
    run_pipeline(month_files(202505))

    load.assert_called_once()
    df, config, source_month = load.call_args.args
    assert source_month == 202505
    assert len(df) == 4
    assert config.full_table_id == "proyecto.citibike.trips"


def test_run_pipeline_devuelve_el_resultado_de_la_carga(month_files, load):
    # Airflow lo pasa a la tarea que verifica la particion.
    load.return_value = {"filas": 4, "inicio_carga": "inicio"}

    assert run_pipeline(month_files(202505)) == {"filas": 4, "inicio_carga": "inicio"}


def test_run_pipeline_pasa_el_cliente_a_la_carga(month_files, load):
    client = object()
    run_pipeline(month_files(202505), client=client)

    assert load.call_args.kwargs["client"] is client


def test_run_pipeline_no_carga_si_el_nombre_no_corresponde_al_mes(month_files, load):
    # Viajes de mayo en archivos con nombre de junio.
    with pytest.raises(SourceMonthMismatchError, match="202506"):
        run_pipeline(month_files(202506))

    load.assert_not_called()


def test_importar_pipeline_no_configura_el_logging():
    # Se corre en un proceso aparte: pytest agrega sus propios handlers al
    # logger raiz y esconderia el problema. Si importar el modulo configurara
    # el logging, se impondria a quien lo importe (por ejemplo, Airflow).
    code = "import logging, citibike_etl.pipeline; print(len(logging.getLogger().handlers))"
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)

    assert result.stdout.strip() == "0"


# --- Un mes completo desde el bucket y linea de comandos ---------------------


def test_run_month_descarga_extrae_y_corre_el_mes(tmp_path):
    csv_paths = [tmp_path / "202606-citibike-tripdata_1.csv", tmp_path / "202606-citibike-tripdata_2.csv"]
    client = object()
    with (
        patch("citibike_etl.pipeline.download_month", return_value=tmp_path / "x.zip") as download,
        patch("citibike_etl.pipeline.extract_month", return_value=csv_paths) as extract,
        patch("citibike_etl.pipeline.run_pipeline") as run,
    ):
        run_month(202606, client=client, raw_dir=tmp_path)

    download.assert_called_once_with(202606, raw_dir=tmp_path)
    extract.assert_called_once_with(tmp_path / "x.zip", 202606)
    # Los CSV que se procesan son los que dice el ZIP, en su orden.
    run.assert_called_once_with([str(p) for p in csv_paths], client=client)


@pytest.fixture
def cli():
    """main() sin leer el .env real y sin correr el pipeline."""
    with (
        patch("citibike_etl.pipeline.load_dotenv"),
        patch("citibike_etl.pipeline.run_month") as run_month_,
        patch("citibike_etl.pipeline.run_pipeline") as run_pipeline_,
    ):
        yield run_month_, run_pipeline_


def test_cli_con_month_corre_el_mes(cli):
    run_month_, run_pipeline_ = cli
    main(["--month", "202606"])

    run_month_.assert_called_once_with(202606)
    run_pipeline_.assert_not_called()


def test_cli_con_rutas_corre_esos_csv(cli):
    run_month_, run_pipeline_ = cli
    main(["a_1.csv", "a_2.csv"])

    run_pipeline_.assert_called_once_with(["a_1.csv", "a_2.csv"])
    run_month_.assert_not_called()


@pytest.mark.parametrize("argv", [[], ["--month", "202606", "a_1.csv"]])
def test_cli_exige_rutas_o_month_pero_no_ambos(cli, argv):
    with pytest.raises(SystemExit):
        main(argv)
