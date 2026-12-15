"""Pruebas de config.BigQueryConfig.from_env (sin tocar Google Cloud)."""

import pytest

from citibike_etl.config import BigQueryConfig


def test_from_env_uses_defaults(monkeypatch):
    monkeypatch.setenv("GCP_PROJECT_ID", "mi-proyecto")
    for var in ("BQ_DATASET_ID", "BQ_TABLE_ID", "BQ_LOCATION"):
        monkeypatch.delenv(var, raising=False)

    config = BigQueryConfig.from_env()

    assert config.full_dataset_id == "mi-proyecto.citibike"
    assert config.full_table_id == "mi-proyecto.citibike.trips"
    assert config.location == "US"


def test_from_env_reads_overrides(monkeypatch):
    monkeypatch.setenv("GCP_PROJECT_ID", "mi-proyecto")
    monkeypatch.setenv("BQ_DATASET_ID", "otro")
    monkeypatch.setenv("BQ_TABLE_ID", "viajes")
    monkeypatch.setenv("BQ_LOCATION", "EU")

    config = BigQueryConfig.from_env()

    assert config.full_table_id == "mi-proyecto.otro.viajes"
    assert config.location == "EU"


def test_from_env_fails_without_project(monkeypatch):
    monkeypatch.delenv("GCP_PROJECT_ID", raising=False)

    with pytest.raises(EnvironmentError, match="GCP_PROJECT_ID"):
        BigQueryConfig.from_env()


@pytest.mark.parametrize("campo, valor", [
    ("project_id", "proyecto`; DROP TABLE x; --"),
    ("dataset_id", "citi bike"),
    ("table_id", ""),
])
def test_rechaza_ids_que_podrian_inyectar_sql(campo, valor):
    valores = {"project_id": "mi-proyecto", "dataset_id": "citibike", "table_id": "trips"}
    valores[campo] = valor

    with pytest.raises(ValueError, match=campo):
        BigQueryConfig(**valores)


def test_acepta_proyecto_con_dominio():
    config = BigQueryConfig(project_id="empresa.com:proyecto-1", dataset_id="d_1", table_id="t")

    assert config.full_table_id == "empresa.com:proyecto-1.d_1.t"
