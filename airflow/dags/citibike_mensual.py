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

logger = logging.getLogger(__name__)

# Dentro del contenedor el paquete esta instalado en site-packages, asi que
# config.RAW_DATA_DIR (calculado desde la ubicacion del paquete) no apunta
# al repo: la carpeta de datos se pasa siempre de forma explicita.
RAW_DIR = Path(os.environ.get("CITIBIKE_RAW_DIR", "/opt/airflow/data/raw"))


def mes_del_intervalo(inicio: datetime) -> int:
    """Mes AAAAMM que procesa una corrida, a partir de data_interval_start."""
    return inicio.year * 100 + inicio.month


# Los imports del paquete (pandas, BigQuery) van DENTRO de cada tarea: el
# dag-processor vuelve a leer este archivo cada pocos segundos, y si los
# importara aqui cada lectura cargaria librerias pesadas que solo usan las
# tareas al ejecutarse.


@task.sensor(
    mode="reschedule",
    poke_interval=timedelta(hours=6),
    timeout=timedelta(days=25),
)
def esperar_publicacion(data_interval_start=None) -> PokeReturnValue:
    """
    Revisa cada 6 horas si Citi Bike ya publico el ZIP del mes.

    En modo reschedule el sensor libera su proceso entre revisiones. Citi
    Bike suele publicar en los primeros dias del mes siguiente; en un
    backfill de meses viejos pasa en la primera revision. Un error de red
    o de S3 hace fallar la revision (y se reintenta), no se confunde con
    "todavia no publicado".
    """
    from citibike_etl.download import esta_publicado

    mes = mes_del_intervalo(data_interval_start)
    return PokeReturnValue(is_done=esta_publicado(mes), xcom_value=mes)


@task(retries=3, retry_delay=timedelta(minutes=2), retry_exponential_backoff=True)
def descargar(mes: int) -> str:
    """Descarga el ZIP (lo salta si ya esta completo). Por XCom solo viaja la ruta."""
    from citibike_etl.download import download_month

    return str(download_month(mes, raw_dir=RAW_DIR))


@task
def extraer(zip_path: str, mes: int) -> list[str]:
    """Valida la lista de archivos del ZIP y extrae sus CSV."""
    from citibike_etl.download import extract_month

    return [str(path) for path in extract_month(Path(zip_path), mes)]


@task(execution_timeout=timedelta(hours=1))
def limpiar_y_cargar(csv_paths: list[str]) -> None:
    """
    Limpia el mes completo y reemplaza su particion en BigQuery.

    Es una sola tarea a proposito: el DataFrame de un mes (~3.6 GB en
    memoria) no puede pasar de una tarea a otra por XCom.
    """
    from citibike_etl.pipeline import run_pipeline

    run_pipeline(csv_paths)


@task
def verificar_particion(mes: int, dag_run=None) -> dict:
    """
    Comprueba que ESTA corrida escribio la particion del mes.

    Falla si la particion no existe, si esta vacia o si se modifico por
    ultima vez antes de que empezara la corrida (la carga no la toco).
    Devuelve la huella (filas, bytes, ultima modificacion) para el log.
    """
    from google.cloud import bigquery

    from citibike_etl.config import BigQueryConfig
    from citibike_etl.load import resumen_particion

    config = BigQueryConfig.from_env()
    client = bigquery.Client(project=config.project_id, location=config.location)
    huella = resumen_particion(client, config, mes)

    if huella is None or huella["filas"] == 0:
        raise ValueError(f"La particion {mes} no existe o esta vacia en {config.full_table_id}.")
    if huella["modificada"] < dag_run.start_date:
        raise ValueError(
            f"La particion {mes} se modifico por ultima vez el {huella['modificada']}, "
            f"antes de que empezara la corrida ({dag_run.start_date}): la carga no la reemplazo."
        )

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
    # Una corrida a la vez: dos corridas del mismo mes escribirian al mismo
    # .part, y cada mes pide ~3.6 GB de RAM.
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
    # verificar_particion recibe el mes del sensor, no de la carga: la
    # dependencia se declara a mano para que corra despues de cargar.
    carga >> verificar_particion(mes)


citibike_mensual()
