"""
Pruebas del DAG citibike_mensual.

Necesitan Airflow instalado, asi que no las corre el pytest normal del
repo (testpaths = tests/): corren dentro de la imagen de Airflow, en el
job "dag" del CI. Solo leen el DAG; no tocan la red ni BigQuery.
"""

from __future__ import annotations

import importlib
import importlib.util
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from airflow.dag_processing.dagbag import DagBag
from airflow.sdk import CronDataIntervalTimetable
from airflow.sdk.exceptions import AirflowFailException
from airflow.timetables.interval import CronDataIntervalTimetable as CronDataIntervalTimetableNucleo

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
        # Recibe el mes del sensor y lo que reporto la carga.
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
    descargar = dag.get_task("descargar")
    assert descargar.retries == 3
    # Es un multiplicador: True vale 1.0 y dejaria la espera constante.
    assert descargar.retry_exponential_backoff == 2.0
    assert dag.get_task("limpiar_y_cargar").execution_timeout == timedelta(hours=1)


def test_el_sensor_aguanta_caidas_largas_de_la_red(dag):
    sensor = dag.get_task("esperar_publicacion")

    assert sensor.retries == 6
    assert sensor.retry_delay == timedelta(minutes=30)


def test_extraer_no_reintenta(dag):
    # Un ZIP danado se renombra a .bad: reintentar solo daria "archivo no
    # encontrado". Se repite con Clear desde descargar.
    assert dag.get_task("extraer").retries == 0


def test_una_carga_a_la_vez_aunque_haya_varias_corridas(dag):
    # El backfill no respeta max_active_runs del DAG (usa el suyo, 10 por
    # defecto): este limite cuenta las cargas de TODAS las corridas.
    assert dag.get_task("limpiar_y_cargar").max_active_tis_per_dag == 1


def test_el_sensor_falla_sin_intervalo_de_datos(dag):
    # Un disparo manual sin logical_date no tiene intervalo: no hay mes.
    sensor = dag.get_task("esperar_publicacion")

    with pytest.raises(AirflowFailException, match="2026-12-01 procesa 202611"):
        sensor.python_callable(data_interval_start=None)


@pytest.mark.parametrize(
    ("logical_date", "mes"),
    [
        (datetime(2026, 11, 1, tzinfo=timezone.utc), 202610),
        (datetime(2026, 11, 20, tzinfo=timezone.utc), 202610),
        (datetime(2026, 12, 1, tzinfo=timezone.utc), 202611),
    ],
)
def test_un_disparo_manual_procesa_el_ultimo_mes_completo(modulo_dag, logical_date, mes):
    # Fija lo que dice el mensaje del sensor: en un disparo manual Airflow
    # toma como intervalo el ultimo periodo COMPLETO antes del logical_date
    # (infer_manual_data_interval del timetable de nucleo; el del SDK no lo
    # expone). Un backfill, en cambio, usa el inicio del mes tal cual.
    timetable = CronDataIntervalTimetableNucleo("0 0 1 * *", timezone="UTC")
    intervalo = timetable.infer_manual_data_interval(run_after=logical_date)

    assert modulo_dag.mes_del_intervalo(intervalo.start) == mes


def test_la_carga_sobrevive_el_viaje_por_xcom(modulo_dag):
    inicio = datetime(2026, 12, 16, 6, 20, 5, 123000, tzinfo=timezone.utc)
    carga = {"filas": 3729718, "inicio_carga": inicio}

    mensaje = modulo_dag.carga_a_xcom(carga)

    assert mensaje == {"filas": 3729718, "inicio_carga": "2026-12-16T06:20:05.123000+00:00"}
    assert modulo_dag.carga_desde_xcom(mensaje) == carga


@pytest.mark.parametrize("task_id", ["limpiar_y_cargar", "verificar_particion"])
def test_los_dict_viajan_como_un_solo_xcom(dag, task_id):
    # Con "-> dict" Airflow infiere multiple_outputs=True y guarda ademas un
    # XCom por clave; aqui no hace falta.
    assert dag.get_task(task_id).multiple_outputs is False


@pytest.mark.parametrize(
    ("modulo", "funcion"),
    [
        ("citibike_etl.download", "esta_publicado"),
        ("citibike_etl.download", "download_month"),
        ("citibike_etl.download", "extract_month"),
        ("citibike_etl.pipeline", "run_pipeline"),
        ("citibike_etl.load", "resumen_particion"),
        ("citibike_etl.load", "verificar_carga"),
        ("citibike_etl.config", "BigQueryConfig"),
    ],
)
def test_existen_las_funciones_que_usan_las_tareas(modulo, funcion):
    # Las tareas importan el paquete al ejecutarse, no al cargar el DAG: si
    # una funcion cambia de nombre, el DAG cargaria bien y fallaria al correr.
    # Revisa el paquete INSTALADO en la imagen: en local, reconstruirla antes.
    assert callable(getattr(importlib.import_module(modulo), funcion, None))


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
