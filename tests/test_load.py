"""Pruebas de citibike_etl.load con un cliente de BigQuery simulado."""

from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from google.cloud import bigquery

from citibike_etl.config import BigQueryConfig
from citibike_etl.load import (
    PARTITION_FIELD,
    TABLE_SCHEMA,
    ensure_table,
    load_to_bigquery,
    resumen_particion,
    verificar_carga,
)

CONFIG = BigQueryConfig(project_id="proyecto", dataset_id="citibike", table_id="trips")
SCHEMA_COLUMNS = [field.name for field in TABLE_SCHEMA if field.name != PARTITION_FIELD]


@pytest.fixture
def client():
    """Cliente simulado: la tabla "se crea" tal como se pidio."""
    fake = MagicMock()
    fake.create_table.side_effect = lambda table, exists_ok: table
    with patch("citibike_etl.load.bigquery.Client", return_value=fake):
        yield fake


@pytest.fixture
def df():
    """Dos filas con todas las columnas del esquema (los valores dan igual: el cliente es simulado)."""
    frame = pd.DataFrame({column: [None, None] for column in SCHEMA_COLUMNS})
    frame["ride_id"] = ["A1", "A2"]
    return frame


def test_carga_solo_las_columnas_del_esquema(client, df):
    load_to_bigquery(df.assign(columna_nueva=1), CONFIG, 202602)

    loaded = client.load_table_from_dataframe.call_args.args[0]
    assert list(loaded.columns) == SCHEMA_COLUMNS + [PARTITION_FIELD]


def test_falta_una_columna_del_esquema_falla_sin_tocar_bigquery(client, df):
    with pytest.raises(ValueError, match="trip_duration_minutes"):
        load_to_bigquery(df.drop(columns="trip_duration_minutes"), CONFIG, 202602)

    client.create_table.assert_not_called()
    client.load_table_from_dataframe.assert_not_called()


def test_carga_solo_reemplaza_la_particion_del_mes(client, df):
    load_to_bigquery(df, CONFIG, 202602)

    args, kwargs = client.load_table_from_dataframe.call_args
    assert args[1] == "proyecto.citibike.trips$202602"
    assert kwargs["job_config"].write_disposition == "WRITE_TRUNCATE"
    assert kwargs["job_config"].schema_update_options == ["ALLOW_FIELD_ADDITION"]


def test_carga_agrega_source_month_sin_modificar_el_original(client, df):
    load_to_bigquery(df, CONFIG, 202602)

    loaded = client.load_table_from_dataframe.call_args.args[0]
    assert loaded["source_month"].tolist() == [202602, 202602]
    assert "source_month" not in df.columns


def test_carga_espera_el_job_y_propaga_su_error(client, df):
    client.load_table_from_dataframe.return_value.result.side_effect = RuntimeError("fallo")

    with pytest.raises(RuntimeError, match="fallo"):
        load_to_bigquery(df, CONFIG, 202602)


def test_carga_devuelve_filas_e_inicio_segun_bigquery(client, df):
    # Los dos datos vienen del job (relojes y contadores de BigQuery), no de
    # la maquina que carga: asi un reloj local desfasado no afecta la
    # verificacion posterior.
    inicio = datetime(2026, 12, 16, 6, 20, tzinfo=timezone.utc)
    job = client.load_table_from_dataframe.return_value
    job.output_rows = 2
    job.started = inicio

    assert load_to_bigquery(df, CONFIG, 202602) == {"filas": 2, "inicio_carga": inicio}


@pytest.mark.parametrize("dato", ["output_rows", "started"])
def test_carga_falla_claro_si_bigquery_no_reporta_el_job(client, df, dato):
    job = client.load_table_from_dataframe.return_value
    job.output_rows = 2
    job.started = datetime(2026, 12, 16, 6, 20, tzinfo=timezone.utc)
    setattr(job, dato, None)

    with pytest.raises(RuntimeError, match=dato):
        load_to_bigquery(df, CONFIG, 202602)


def test_carga_vacia_falla_sin_tocar_bigquery(client, df):
    with pytest.raises(ValueError, match="202602"):
        load_to_bigquery(df.head(0), CONFIG, 202602)

    client.load_table_from_dataframe.assert_not_called()


def test_crea_dataset_y_tabla_particionada(client, df):
    load_to_bigquery(df, CONFIG, 202602)

    assert client.create_dataset.call_args.kwargs == {"exists_ok": True}
    table = client.create_table.call_args.args[0]
    assert table.range_partitioning.field == "source_month"
    assert table.time_partitioning is None
    assert table.clustering_fields == ["started_at"]


def test_tabla_existente_sin_particion_falla_sin_cargar(client, df):
    client.create_table.side_effect = lambda table, exists_ok: bigquery.Table(CONFIG.full_table_id)

    with pytest.raises(RuntimeError, match="no esta particionada"):
        load_to_bigquery(df, CONFIG, 202602)

    client.load_table_from_dataframe.assert_not_called()


def test_usa_el_cliente_recibido_sin_crear_otro(df):
    # Asi lo usara Airflow: el cliente viene del hook, con las credenciales de su conexion.
    fake = MagicMock()
    fake.create_table.side_effect = lambda table, exists_ok: table

    with patch("citibike_etl.load.bigquery.Client") as client_class:
        load_to_bigquery(df, CONFIG, 202602, client=fake)

    client_class.assert_not_called()
    fake.load_table_from_dataframe.assert_called_once()


def test_sin_cliente_crea_uno_con_proyecto_y_region(client, df):
    with patch("citibike_etl.load.bigquery.Client", return_value=client) as client_class:
        load_to_bigquery(df, CONFIG, 202602)

    client_class.assert_called_once_with(project="proyecto", location="US")


def test_tabla_existente_con_otra_particion_falla():
    fake = MagicMock()
    other = bigquery.Table(CONFIG.full_table_id)
    other.range_partitioning = bigquery.RangePartitioning(
        field="otro", range_=bigquery.PartitionRange(start=0, end=10, interval=1)
    )
    fake.create_table.return_value = other

    with pytest.raises(RuntimeError, match="source_month"):
        ensure_table(fake, CONFIG)


# --- Resumen de una particion -----------------------------------------------


def test_resumen_particion_devuelve_la_huella_del_mes(client):
    modificada = datetime(2026, 12, 1, 10, 30, tzinfo=timezone.utc)
    fila = {"total_rows": 1234, "total_logical_bytes": 56789, "last_modified_time": modificada}
    client.query.return_value.result.return_value = iter([fila])

    resumen = resumen_particion(client, CONFIG, 202606)

    assert resumen == {"filas": 1234, "bytes": 56789, "modificada": modificada}


def test_resumen_particion_inexistente_devuelve_none(client):
    client.query.return_value.result.return_value = iter([])

    assert resumen_particion(client, CONFIG, 202606) is None


def test_resumen_particion_usa_parametros_y_la_region(client):
    client.query.return_value.result.return_value = iter([])

    resumen_particion(client, CONFIG, 202606)

    sql = client.query.call_args.args[0]
    kwargs = client.query.call_args.kwargs
    parametros = {p.name: (p.type_, p.value) for p in kwargs["job_config"].query_parameters}
    assert parametros == {"tabla": ("STRING", "trips"), "particion": ("STRING", "202606")}
    assert "202606" not in sql
    assert "proyecto.citibike.INFORMATION_SCHEMA.PARTITIONS" in sql
    assert kwargs["location"] == CONFIG.location


@pytest.mark.parametrize("month", [202613, 20260, "202606"])
def test_resumen_particion_rechaza_meses_no_validos_sin_tocar_bigquery(client, month):
    with pytest.raises(ValueError, match="AAAAMM"):
        resumen_particion(client, CONFIG, month)

    client.query.assert_not_called()


# --- Verificacion de una carga ----------------------------------------------

INICIO = datetime(2026, 12, 16, 6, 20, tzinfo=timezone.utc)
CARGA = {"filas": 1234, "inicio_carga": INICIO}


def _huella(filas=1234, modificada=INICIO):
    return {"filas": filas, "bytes": 999, "modificada": modificada}


@pytest.mark.parametrize("modificada", [INICIO, datetime(2026, 12, 16, 6, 21, tzinfo=timezone.utc)])
def test_verificar_carga_acepta_la_particion_que_escribio_la_carga(modificada):
    verificar_carga(202606, _huella(modificada=modificada), CARGA)


def test_verificar_carga_falla_si_la_particion_no_existe():
    with pytest.raises(ValueError, match="202606 no existe"):
        verificar_carga(202606, None, CARGA)


def test_verificar_carga_falla_si_las_filas_no_coinciden():
    with pytest.raises(ValueError, match="1233 filas.*1234"):
        verificar_carga(202606, _huella(filas=1233), CARGA)


def test_verificar_carga_falla_si_la_particion_es_anterior_a_la_carga():
    antes = datetime(2026, 12, 13, 2, 0, tzinfo=timezone.utc)

    with pytest.raises(ValueError, match="antes de que empezara la carga"):
        verificar_carga(202606, _huella(modificada=antes), CARGA)
