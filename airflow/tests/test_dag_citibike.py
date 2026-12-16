"""
Pruebas del DAG citibike_mensual.

Necesitan Airflow instalado, asi que no las corre el pytest normal del
repo (testpaths = tests/): corren dentro de la imagen de Airflow, en el
job "dag" del CI. Solo leen el DAG; no tocan la red ni BigQuery.
"""

from __future__ import annotations

import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag
from airflow.sdk import CronDataIntervalTimetable

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
DAG_ID = "citibike_mensual"


@pytest.fixture(scope="module")
def dagbag():
    # En Airflow 3.3 DagBag ya no tiene include_examples: los ejemplos son
    # un bundle aparte y aqui solo se lee la carpeta indicada.
    return DagBag(dag_folder=str(DAGS_DIR))


@pytest.fixture(scope="module")
def dag(dagbag):
    return dagbag.dags[DAG_ID]


@pytest.fixture(scope="module")
def modulo_dag():
    """El archivo del DAG como modulo, para probar sus funciones auxiliares."""
    spec = importlib.util.spec_from_file_location("citibike_mensual", DAGS_DIR / "citibike_mensual.py")
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


def test_los_dags_cargan_sin_errores(dagbag):
    assert dagbag.import_errors == {}
    assert DAG_ID in dagbag.dags


def test_tareas_y_dependencias(dag):
    dependencias = {task.task_id: task.upstream_task_ids for task in dag.tasks}

    assert dependencias == {
        "esperar_publicacion": set(),
        "descargar": {"esperar_publicacion"},
        "extraer": {"esperar_publicacion", "descargar"},
        "limpiar_y_cargar": {"extraer"},
        # Corre despues de la carga aunque el mes lo recibe del sensor.
        "verificar_particion": {"esperar_publicacion", "limpiar_y_cargar"},
    }


def test_una_corrida_a_la_vez_y_sin_catchup(dag):
    assert dag.max_active_runs == 1
    assert dag.catchup is False


def test_usa_intervalos_mensuales_de_datos(dag):
    # Un cron escrito como texto usaria CronTriggerTimetable, sin intervalo.
    assert isinstance(dag.timetable, CronDataIntervalTimetable)
    assert dag.timetable.expression == "0 0 1 * *"


def test_el_sensor_libera_su_proceso_entre_revisiones(dag):
    sensor = dag.get_task("esperar_publicacion")

    assert sensor.mode == "reschedule"
    assert sensor.poke_interval == timedelta(hours=6).total_seconds()
    assert sensor.timeout == timedelta(days=25).total_seconds()


def test_reintentos_y_limite_de_tiempo(dag):
    assert dag.get_task("descargar").retries == 3
    assert dag.get_task("descargar").retry_exponential_backoff
    assert dag.get_task("limpiar_y_cargar").execution_timeout == timedelta(hours=1)


@pytest.mark.parametrize(
    ("inicio", "mes"),
    [
        (datetime(2026, 6, 1, tzinfo=timezone.utc), 202606),
        (datetime(2026, 11, 1, tzinfo=timezone.utc), 202611),
        (datetime(2027, 1, 1, tzinfo=timezone.utc), 202701),
    ],
)
def test_mes_del_intervalo(modulo_dag, inicio, mes):
    assert modulo_dag.mes_del_intervalo(inicio) == mes
