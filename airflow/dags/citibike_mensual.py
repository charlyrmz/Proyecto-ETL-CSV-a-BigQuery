"""
DAG mensual de Citi Bike: espera a que se publique el mes, lo descarga,
lo extrae, lo limpia y lo carga a BigQuery, y verifica la particion.

Cada corrida procesa el mes de su intervalo de datos: la corrida del
intervalo [2026-06-01, 2026-07-01) procesa 202606 y se dispara el
2026-07-01. Como la carga reemplaza solo la particion de ese mes
(WRITE_TRUNCATE sobre trips$AAAAMM), repetir una corrida o un backfill
deja la tabla igual: es idempotente.

La logica vive en el paquete citibike_etl; este archivo solo orquesta.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import CronDataIntervalTimetable, PokeReturnValue, dag, task
from airflow.sdk.exceptions import AirflowFailException

logger = logging.getLogger(__name__)

# Dentro del contenedor el paquete esta instalado en site-packages, asi que
# config.RAW_DATA_DIR (calculado desde la ubicacion del paquete) no apunta
# al repo: la carpeta de datos se pasa siempre de forma explicita.
RAW_DIR = Path(os.environ.get("CITIBIKE_RAW_DIR", "/opt/airflow/data/raw"))


def mes_del_intervalo(inicio: datetime) -> int:
    """Mes AAAAMM que procesa una corrida, a partir de data_interval_start."""
    return inicio.year * 100 + inicio.month


def carga_a_xcom(carga: dict) -> dict:
    """Resultado de run_pipeline en forma de texto para XCom (fecha en ISO 8601)."""
    return {"filas": carga["filas"], "inicio_carga": carga["inicio_carga"].isoformat()}


def carga_desde_xcom(mensaje: dict) -> dict:
    """Inverso de carga_a_xcom: la fecha conserva su zona horaria (UTC)."""
    return {"filas": mensaje["filas"], "inicio_carga": datetime.fromisoformat(mensaje["inicio_carga"])}


# Los imports del paquete (pandas, BigQuery) van DENTRO de cada tarea: el
# dag-processor vuelve a leer este archivo cada pocos segundos, y si los
# importara aqui cada lectura cargaria librerias pesadas que solo usan las
# tareas al ejecutarse.


@task.sensor(
    mode="reschedule",
    poke_interval=timedelta(hours=6),
    # Ojo: el limite es POR INTENTO. Cada reintento (abajo) empieza a contar
    # de nuevo, asi que un error de red tardio puede alargar la espera.
    timeout=timedelta(days=25),
    # Un error de red hace fallar la revision; con 6 reintentos cada 30 min
    # la corrida aguanta una caida de S3 o de la red de unas 3 horas.
    retries=6,
    retry_delay=timedelta(minutes=30),
)
def esperar_publicacion(data_interval_start=None) -> PokeReturnValue:
    """
    Revisa cada 6 horas si Citi Bike ya publico el ZIP del mes.

    En modo reschedule el sensor libera su proceso entre revisiones. Citi
    Bike suele publicar en los primeros dias del mes siguiente; en un
    backfill de meses viejos pasa en la primera revision. Un error de red
    o de S3 hace fallar la revision (y se reintenta), no se confunde con
    "todavia no publicado".

    Una corrida disparada a mano sin logical_date no tiene intervalo de
    datos, y por lo tanto no tiene mes: falla de inmediato, sin reintentos.
    Con logical_date, Airflow toma el ultimo mes COMPLETO antes de esa
    fecha: 2026-11-01 procesa 202610, no 202611.
    """
    if data_interval_start is None:
        raise AirflowFailException(
            "La corrida no tiene intervalo de datos, asi que no tiene mes. Para un mes "
            "concreto usa `airflow backfill create --from-date 2026-11-01 --to-date "
            "2026-11-01`; si la disparas a mano, el logical_date debe caer en el mes "
            "SIGUIENTE: 2026-12-01 procesa 202611."
        )

    from citibike_etl.download import esta_publicado

    mes = mes_del_intervalo(data_interval_start)
    return PokeReturnValue(is_done=esta_publicado(mes), xcom_value=mes)


# retry_exponential_backoff es un multiplicador: 2.0 duplica la espera en
# cada reintento (~2, 4, 8 min; Airflow le suma una variacion aleatoria).
# Con True (1.0) la espera seria constante.
@task(retries=3, retry_delay=timedelta(minutes=2), retry_exponential_backoff=2.0)
def descargar(mes: int) -> str:
    """Descarga el ZIP (lo salta si ya esta completo). Por XCom solo viaja la ruta."""
    from citibike_etl.download import download_month

    return str(download_month(mes, raw_dir=RAW_DIR))


@task(retries=0)
def extraer(zip_path: str, mes: int) -> list[str]:
    """
    Valida la lista de archivos del ZIP y extrae sus CSV.

    Sin reintentos: si el ZIP esta danado, extract_month lo renombra a .bad
    y un reintento solo diria "archivo no encontrado". Para repetirlo se
    limpia (Clear) desde descargar, que baja el ZIP de nuevo.
    """
    from citibike_etl.download import extract_month

    return [str(path) for path in extract_month(Path(zip_path), mes)]


# max_active_tis_per_dag=1: una sola carga a la vez entre TODAS las
# corridas del DAG. Un backfill no respeta max_active_runs del DAG (usa el
# suyo, 10 por defecto), y dos meses a la vez no caben en la memoria del
# contenedor. Las demas tareas si pueden adelantarse: gastan poca memoria.
# multiple_outputs=False: con "-> dict" Airflow lo infiere en True y guarda
# un XCom extra por cada clave del dict.
@task(execution_timeout=timedelta(hours=1), max_active_tis_per_dag=1, multiple_outputs=False)
def limpiar_y_cargar(csv_paths: list[str]) -> dict:
    """
    Limpia el mes completo y reemplaza su particion en BigQuery.

    Es una sola tarea a proposito: el proceso llega a ~3.6 GB de memoria y
    el DataFrame del mes no puede pasar de una tarea a otra por XCom. Por
    XCom solo viajan las filas cargadas y la hora de inicio del job.
    """
    from citibike_etl.pipeline import run_pipeline

    return carga_a_xcom(run_pipeline(csv_paths))


@task(multiple_outputs=False)
def verificar_particion(mes: int, carga: dict) -> dict:
    """
    Comprueba que la particion del mes es la que escribio limpiar_y_cargar.

    Compara la particion con lo que reporto el job de carga: mismas filas
    y modificada despues de que empezo el job (ver load.verificar_carga).
    No usa la hora de inicio de la corrida: Airflow la reinicia al limpiar
    (Clear) una tarea, y la verificacion fallaria en falso.
    Devuelve la huella (filas, bytes, ultima modificacion) para el log.
    """
    from google.cloud import bigquery

    from citibike_etl.config import BigQueryConfig
    from citibike_etl.load import resumen_particion, verificar_carga

    config = BigQueryConfig.from_env()
    client = bigquery.Client(project=config.project_id, location=config.location)
    huella = resumen_particion(client, config, mes)
    verificar_carga(mes, huella, carga_desde_xcom(carga))

    resultado = {
        "mes": mes,
        "filas": huella["filas"],
        "bytes": huella["bytes"],
        "modificada": huella["modificada"].isoformat(),
    }
    logger.info("Particion verificada: %s", resultado)
    return resultado


@dag(
    dag_id="citibike_mensual",
    # Timetable de intervalos explicito: en Airflow 3 un cron escrito como
    # texto usa CronTriggerTimetable, que no tiene intervalo de datos. Con
    # este, data_interval_start es el primer dia del mes que se procesa.
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=datetime(2026, 6, 1, tzinfo=timezone.utc),
    # Los meses pasados se cargan con `airflow backfill create`, no solos al
    # activar el DAG.
    catchup=False,
    # Una corrida programada a la vez: dos corridas del mismo mes escribirian
    # al mismo .part. Ojo: el backfill no respeta este valor (ver
    # limpiar_y_cargar); se le pasa --max-active-runs 1.
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["citibike", "bigquery"],
    doc_md=__doc__,
)
def citibike_mensual():
    mes = esperar_publicacion()
    zip_path = descargar(mes)
    csv_paths = extraer(zip_path, mes)
    carga = limpiar_y_cargar(csv_paths)
    verificar_particion(mes, carga)


citibike_mensual()
