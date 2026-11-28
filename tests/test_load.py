"""Pruebas de citibike_etl.load con un cliente de BigQuery simulado."""

from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from google.cloud import bigquery

from citibike_etl.config import BigQueryConfig
from citibike_etl.load import ensure_table, load_to_bigquery

CONFIG = BigQueryConfig(project_id="proyecto", dataset_id="citibike", table_id="trips")


@pytest.fixture
def client():
    """Cliente simulado: la tabla "se crea" tal como se pidio."""
    fake = MagicMock()
    fake.create_table.side_effect = lambda table, exists_ok: table
    with patch("citibike_etl.load.bigquery.Client", return_value=fake):
        yield fake


@pytest.fixture
def df():
    return pd.DataFrame({"ride_id": ["A1", "A2"]})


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


def test_tabla_existente_con_otra_particion_falla():
    fake = MagicMock()
    other = bigquery.Table(CONFIG.full_table_id)
    other.range_partitioning = bigquery.RangePartitioning(
        field="otro", range_=bigquery.PartitionRange(start=0, end=10, interval=1)
    )
    fake.create_table.return_value = other

    with pytest.raises(RuntimeError, match="source_month"):
        ensure_table(fake, CONFIG)
